/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#include "resultBlockBuilder.h"

#include "query.h"
#include "tlog.h"
#include "tmsg.h"
#include "ttypes.h"
#include "tcompression.h"
#include "tglobal.h"
#include "tutil.h"

#define RB_META_CHUNK_SIZE (16 * 1024)
#define RB_DATA_CHUNK_SIZE (64 * 1024)
/* Payloads up to this size are copied into one piece so a sealed block does not pin the builder's
 * minimum-size chunks (16KB per meta stream, 64KB per data stream). */
#define RB_COMPACT_LIMIT (256 * 1024)

/* Header fields before the per-column description: version, total length, rows, cols, flag, gid. */
#define RB_HEADER_FIXED_LEN (4 + 4 + 4 + 4 + 4 + 8)
/* Every column contributes its type byte and 4-byte width, plus a 4-byte payload length. */
#define RB_HEADER_COL_LEN (1 + 4 + 4)

typedef struct SRBChunk {
  struct SRBChunk* next;
  int32_t          used;
  int32_t          cap;
  char             data[];
} SRBChunk;

typedef struct {
  SRBChunk* head;
  SRBChunk* tail;
  int64_t   bytes; /* bytes appended to this stream */
  int64_t   bits;  /* fixed-width meta stream: bits appended */
  int32_t   baseSize;
} SRBStream;

typedef struct {
  int8_t    type;
  int32_t   bytes;
  uint8_t   precision;
  uint8_t   scale;
  bool      isVar;
  SRBStream meta;
  SRBStream data;
} SRBColumn;

struct SRBBuilder {
  bool       internal;
  int32_t    numOfCols;
  SRBColumn* cols;
  int64_t    rows;
  int64_t    estBytes;
  uint64_t   groupId;
  int32_t    scanPhase;
  bool       blankFill;
  uint8_t    scanFlag;
  uint64_t   baseGid;
  int16_t*   slotIds;
  int32_t    metaSize;
  int32_t    headerLen;
  int32_t    tailLen;
  char*      header;
  char*      tail;
};

typedef struct {
  SRBChunk* metaTail;
  int32_t   metaUsed;
  int64_t   metaBytes;
  int64_t   metaBits;
  uint8_t   metaLastByte;
  SRBChunk* dataTail;
  int32_t   dataUsed;
  int64_t   dataBytes;
} SRBColumnCheckpoint;

typedef struct {
  int64_t            rows;
  int64_t            estBytes;
  SRBColumnCheckpoint cols[];
} SRBCheckpoint;

static SRBChunk* rbChunkNew(int32_t cap) {
  if (cap <= 0) {
    return NULL;
  }
  SRBChunk* p = (SRBChunk*)taosMemoryMalloc(sizeof(SRBChunk) + cap);
  if (p == NULL) {
    return NULL;
  }
  p->next = NULL;
  p->used = 0;
  p->cap = cap;
  return p;
}

static void rbStreamDestroy(SRBStream* s) {
  SRBChunk* p = s->head;
  while (p != NULL) {
    SRBChunk* next = p->next;
    taosMemoryFree(p);
    p = next;
  }
  s->head = NULL;
  s->tail = NULL;
  s->bytes = 0;
  s->bits = 0;
}

/* Expose at least `need` contiguous bytes at the tail of the stream. */
static char* rbStreamReserve(SRBStream* s, int32_t need) {
  if (need <= 0) {
    return s->tail != NULL ? s->tail->data + s->tail->used : NULL;
  }
  if (s->tail != NULL && s->tail->cap - s->tail->used >= need) {
    return s->tail->data + s->tail->used;
  }
  int32_t cap = s->baseSize > need ? s->baseSize : need;
  SRBChunk* p = rbChunkNew(cap);
  if (p == NULL) {
    return NULL;
  }
  if (s->tail != NULL) {
    s->tail->next = p;
  } else {
    s->head = p;
  }
  s->tail = p;
  return p->data;
}

/*
 * Append nbits bits from src (MSB-first, same order as the null bitmap: row 0 is bit 7 of byte 0)
 * at the current bit position. The bits past `bits` in the last byte are always kept zero, so a
 * checkpoint only needs to remember that one byte.
 */
static int32_t rbAppendBits(SRBStream* s, const uint8_t* src, int32_t nbits) {
  if (nbits <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int64_t oldBits = s->bits;
  int64_t newBits = oldBits + nbits;
  int32_t oldBytes = (int32_t)((oldBits + 7) >> 3);
  int32_t newBytes = (int32_t)((newBits + 7) >> 3);
  int32_t addBytes = newBytes - oldBytes;
  int32_t shift = (int32_t)(oldBits & 7);

  if (s->tail == NULL) {
    int32_t cap = s->baseSize > newBytes ? s->baseSize : newBytes;
    SRBChunk* p = rbChunkNew(cap);
    if (p == NULL) {
      return terrno;
    }
    s->head = s->tail = p;
    shift = 0;
  }

  if (shift != 0 && s->tail->cap - s->tail->used < addBytes) {
    /* Keep the partial byte at the head of the new chunk so the append stays contiguous. */
    uint8_t last = (uint8_t)s->tail->data[s->tail->used - 1];
    s->tail->used -= 1;
    int32_t cap = s->baseSize > addBytes + 1 ? s->baseSize : addBytes + 1;
    SRBChunk* p = rbChunkNew(cap);
    if (p == NULL) {
      return terrno;
    }
    p->data[0] = (char)last;
    p->used = 1;
    s->tail->next = p;
    s->tail = p;
  } else if (shift == 0 && s->tail->cap - s->tail->used < addBytes) {
    int32_t cap = s->baseSize > addBytes ? s->baseSize : addBytes;
    SRBChunk* p = rbChunkNew(cap);
    if (p == NULL) {
      return terrno;
    }
    s->tail->next = p;
    s->tail = p;
  }

  int32_t startInTail = shift != 0 ? s->tail->used - 1 : s->tail->used;
  uint8_t* dst = (uint8_t*)s->tail->data + startInTail;

  if (shift != 0) {
    /* Keep the already-appended high bits of the partial byte. */
    dst[0] &= (uint8_t)(0xFFu << (8 - shift));
  }
  if (addBytes > 0) {
    memset(dst + (shift != 0 ? 1 : 0), 0, addBytes);
  }

  /*
   * The bitmap append is a bulk byte copy, not a per-bit loop: one bit per row per column adds
   * up to hundreds of millions of iterations over a large result. A source bitmap that is absent
   * (no nulls) leaves the zeroed destination as is; a byte-aligned destination takes the bytes
   * directly; a shifted destination combines one source byte at a time.
   */
  if (src != NULL) {
    if (shift == 0) {
      int32_t srcBytes = (nbits + 7) >> 3;
      memcpy(dst, src, addBytes < srcBytes ? addBytes : srcBytes);
    } else {
      /* Shift whole source bytes into the MSB-first stream; only the partial byte at the head
       * needs the split across two destination bytes. */
      int32_t dstBytes = 1 + addBytes;
      for (int32_t i = 0; i < nbits; i += 8) {
        uint8_t b = src[i >> 3];
        int32_t pos = shift + i;
        int32_t q = pos >> 3;
        int32_t bit = pos & 7;
        dst[q] |= (uint8_t)(b >> bit);
        if (q + 1 < dstBytes) {
          dst[q + 1] |= (uint8_t)(b << (8 - bit));
        }
      }
    }
  }

  int32_t rem = (int32_t)(newBits & 7);
  int32_t lastIdx = (shift != 0 ? 1 : 0) + addBytes - 1;
  if (rem != 0) {
    dst[lastIdx] &= (uint8_t)(0xFFu << (8 - rem));
  }

  s->tail->used = startInTail + (shift != 0 ? 1 : 0) + addBytes;
  s->bytes = newBytes;
  s->bits = newBits;
  return TSDB_CODE_SUCCESS;
}

static int32_t rbAppendFixedData(SRBStream* s, const SColumnInfoData* pCol, int32_t rows) {
  int32_t len = 0;
  if (pCol->info.type != TSDB_DATA_TYPE_NULL) {
    len = pCol->info.bytes * rows;
  }
  if (len <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  char* dst = rbStreamReserve(s, len);
  if (dst == NULL) {
    return terrno;
  }
  if (pCol->pData != NULL) {
    memcpy(dst, pCol->pData, len);
  } else {
    memset(dst, 0, len);
  }
  s->tail->used += len;
  s->bytes += len;
  return TSDB_CODE_SUCCESS;
}

static int32_t rbAppendVarColumn(SRBColumn* c, const SColumnInfoData* pCol, int32_t rows) {
  int32_t* offsets = pCol->varmeta.offset;
  int32_t* out = NULL;

  char* mdst = rbStreamReserve(&c->meta, rows * (int32_t)sizeof(int32_t));
  if (mdst == NULL) {
    return terrno;
  }
  out = (int32_t*)mdst;

  int32_t code = TSDB_CODE_SUCCESS;
  if (pCol->reassigned && pCol->pData != NULL) {
    /* Re-lay the values compactly and point the offsets at their new positions. */
    int64_t appended = c->data.bytes;
    for (int32_t row = 0; row < rows; ++row) {
      int32_t off = offsets != NULL ? offsets[row] : -1;
      if (off < 0) {
        out[row] = -1;
        continue;
      }
      int32_t len = calcStrBytesByType(pCol->info.type, pCol->pData + off);
      if (len > 0) {
        char* dst = rbStreamReserve(&c->data, len);
        if (dst == NULL) {
          code = terrno;
          break;
        }
        memcpy(dst, pCol->pData + off, len);
        c->data.tail->used += len;
        c->data.bytes += len;
      }
      out[row] = (int32_t)appended;
      appended += len;
    }
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {
    int32_t dataLen = pCol->varmeta.length;
    if (dataLen > 0) {
      char* dst = rbStreamReserve(&c->data, dataLen);
      if (dst == NULL) {
        return terrno;
      }
      if (pCol->pData != NULL) {
        memcpy(dst, pCol->pData, dataLen);
      } else {
        memset(dst, 0, dataLen);
      }
      c->data.tail->used += dataLen;
      c->data.bytes += dataLen;
    }
    int64_t base = c->data.bytes - dataLen;
    for (int32_t row = 0; row < rows; ++row) {
      int32_t off = offsets != NULL ? offsets[row] : -1;
      out[row] = off < 0 ? -1 : (int32_t)(base + off);
    }
  }

  c->meta.tail->used += rows * (int32_t)sizeof(int32_t);
  c->meta.bytes += rows * (int32_t)sizeof(int32_t);
  return TSDB_CODE_SUCCESS;
}

static int32_t rbAppendColumn(SRBColumn* c, const SColumnInfoData* pCol, int32_t rows) {
  if (c->isVar) {
    return rbAppendVarColumn(c, pCol, rows);
  }
  int32_t code = rbAppendBits(&c->meta, pCol->nullbitmap, rows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  return rbAppendFixedData(&c->data, pCol, rows);
}

static int64_t rbColumnMetaBytes(const SRBColumn* c) {
  return c->isVar ? c->meta.bytes : (int64_t)((c->meta.bits + 7) >> 3);
}

static void rbUpdateEstimate(SRBBuilder* b) {
  int64_t total = b->metaSize;
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    total += rbColumnMetaBytes(&b->cols[i]) + b->cols[i].data.bytes;
  }
  b->estBytes = total;
}

bool rbBlockCompatible(const SRBBuilder* b, const SSDataBlock* pBlock) {
  if (b == NULL || pBlock == NULL) {
    return false;
  }
  if (b->groupId != pBlock->info.id.groupId || b->scanPhase != pBlock->info.scanPhase ||
      b->blankFill != pBlock->info.blankFill || b->scanFlag != pBlock->info.scanFlag ||
      b->baseGid != pBlock->info.id.baseGId) {
    return false;
  }
  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  /* A builder may be limited to the plan's output columns while the producing operator's blocks
   * still carry reserved tail columns; those tails are never serialized, so only the leading
   * builder columns have to match. */
  if (numOfCols < b->numOfCols) {
    return false;
  }
  numOfCols = b->numOfCols;
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      return false;
    }
    const SRBColumn* c = &b->cols[i];
    if (c->type != pCol->info.type || c->bytes != pCol->info.bytes || c->precision != pCol->info.precision ||
        c->scale != pCol->info.scale) {
      return false;
    }
    if (b->internal && b->slotIds[i] != pCol->info.slotId) {
      return false;
    }
  }
  return true;
}

int32_t rbCreate(const SSDataBlock* pFirst, bool internal, SRBBuilder** ppBuilder) {
  return rbCreateWithCols(pFirst, internal, 0, ppBuilder);
}

int32_t rbCreateWithCols(const SSDataBlock* pFirst, bool internal, int32_t numOfCols, SRBBuilder** ppBuilder) {
  if (pFirst == NULL || ppBuilder == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SRBBuilder* b = (SRBBuilder*)taosMemoryCalloc(1, sizeof(SRBBuilder));
  if (b == NULL) {
    return terrno;
  }
  b->internal = internal;
  int32_t availableCols = (int32_t)taosArrayGetSize(pFirst->pDataBlock);
  b->numOfCols = numOfCols > 0 && numOfCols < availableCols ? numOfCols : availableCols;
  b->cols = (SRBColumn*)taosMemoryCalloc(b->numOfCols > 0 ? b->numOfCols : 1, sizeof(SRBColumn));
  b->slotIds = (int16_t*)taosMemoryCalloc(b->numOfCols > 0 ? b->numOfCols : 1, sizeof(int16_t));
  if (b->cols == NULL || b->slotIds == NULL) {
    rbDestroy(b);
    return terrno;
  }
  b->groupId = pFirst->info.id.groupId;
  b->scanPhase = pFirst->info.scanPhase;
  b->blankFill = pFirst->info.blankFill;
  b->scanFlag = pFirst->info.scanFlag;
  b->baseGid = pFirst->info.id.baseGId;

  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pFirst->pDataBlock, i);
    if (pCol == NULL) {
      rbDestroy(b);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SRBColumn* c = &b->cols[i];
    c->type = pCol->info.type;
    c->bytes = pCol->info.bytes;
    c->precision = pCol->info.precision;
    c->scale = pCol->info.scale;
    c->isVar = IS_VAR_DATA_TYPE(c->type);
    c->meta.baseSize = RB_META_CHUNK_SIZE;
    c->data.baseSize = RB_DATA_CHUNK_SIZE;
    b->slotIds[i] = pCol->info.slotId;
  }

  b->metaSize = (int32_t)blockDataGetSerialMetaSize(b->numOfCols);
  if (internal) {
    /* scanFlag + baseGid + one slotId per column */
    b->metaSize += (int32_t)(sizeof(uint8_t) + sizeof(uint64_t) + b->numOfCols * sizeof(int16_t));
  }
  b->headerLen = RB_HEADER_FIXED_LEN + b->numOfCols * RB_HEADER_COL_LEN;
  b->tailLen = b->metaSize - b->headerLen;
  b->header = (char*)taosMemoryCalloc(1, b->headerLen > 0 ? b->headerLen : 1);
  b->tail = (char*)taosMemoryCalloc(1, b->tailLen > 0 ? b->tailLen : 1);
  if (b->header == NULL || b->tail == NULL) {
    rbDestroy(b);
    return terrno;
  }

  b->rows = 0;
  rbUpdateEstimate(b);
  *ppBuilder = b;
  return TSDB_CODE_SUCCESS;
}

int32_t rbAppend(SRBBuilder* b, const SSDataBlock* pBlock) {
  if (b == NULL || pBlock == NULL || pBlock->info.rows <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t rows = pBlock->info.rows;
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t code = rbAppendColumn(&b->cols[i], pCol, rows);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  b->rows += rows;
  rbUpdateEstimate(b);
  return TSDB_CODE_SUCCESS;
}

int32_t rbAppendOneColumn(SRBBuilder* b, int32_t col, const SSDataBlock* pBlock) {
  if (b == NULL || pBlock == NULL || pBlock->info.rows <= 0 || col < 0 || col >= b->numOfCols) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, col);
  if (pCol == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return rbAppendColumn(&b->cols[col], pCol, pBlock->info.rows);
}

static int32_t rbAppendSelectedFixed(SRBColumn* c, const SColumnInfoData* pCol, const int32_t* pRowIndexes,
                                     int32_t numOfRows) {
  uint8_t* bits = NULL;
  if (pCol->nullbitmap != NULL) {
    int32_t  nbytes = (numOfRows + 7) >> 3;
    bits = (uint8_t*)taosMemoryCalloc(1, nbytes > 0 ? nbytes : 1);
    if (bits == NULL) {
      return terrno;
    }
    for (int32_t k = 0; k < numOfRows; ++k) {
      int32_t row = pRowIndexes[k];
      if ((pCol->nullbitmap[row >> 3] & (uint8_t)(1u << (7 - (row & 7)))) != 0) {
        bits[k >> 3] |= (uint8_t)(1u << (7 - (k & 7)));
      }
    }
  }
  int32_t code = rbAppendBits(&c->meta, bits, numOfRows);
  taosMemoryFree(bits);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (c->type == TSDB_DATA_TYPE_NULL || c->bytes <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int64_t len = (int64_t)c->bytes * numOfRows;
  char*   dst = rbStreamReserve(&c->data, (int32_t)len);
  if (dst == NULL) {
    return terrno;
  }
  for (int32_t k = 0; k < numOfRows; ++k) {
    if (pCol->pData != NULL) {
      memcpy(dst + (int64_t)k * c->bytes, pCol->pData + (int64_t)pRowIndexes[k] * c->bytes, c->bytes);
    } else {
      memset(dst + (int64_t)k * c->bytes, 0, c->bytes);
    }
  }
  c->data.tail->used += (int32_t)len;
  c->data.bytes += len;
  return TSDB_CODE_SUCCESS;
}

static int32_t rbAppendSelectedVar(SRBColumn* c, const SColumnInfoData* pCol, const int32_t* pRowIndexes,
                                   int32_t numOfRows) {
  int32_t* offsets = pCol->varmeta.offset;
  char*    mdst = rbStreamReserve(&c->meta, numOfRows * (int32_t)sizeof(int32_t));
  if (mdst == NULL) {
    return terrno;
  }
  int32_t* out = (int32_t*)mdst;
  int64_t  appended = c->data.bytes;
  for (int32_t k = 0; k < numOfRows; ++k) {
    int32_t row = pRowIndexes[k];
    int32_t off = offsets != NULL ? offsets[row] : -1;
    if (off < 0) {
      out[k] = -1;
      continue;
    }
    int32_t len = calcStrBytesByType(pCol->info.type, pCol->pData + off);
    if (len > 0) {
      char* dst = rbStreamReserve(&c->data, len);
      if (dst == NULL) {
        return terrno;
      }
      memcpy(dst, pCol->pData + off, len);
      c->data.tail->used += len;
      c->data.bytes += len;
    }
    out[k] = (int32_t)appended;
    appended += len;
  }
  c->meta.tail->used += numOfRows * (int32_t)sizeof(int32_t);
  c->meta.bytes += numOfRows * (int32_t)sizeof(int32_t);
  return TSDB_CODE_SUCCESS;
}

int32_t rbAppendSelectedRows(SRBBuilder* b, const SSDataBlock* pBlock, const int32_t* pRowIndexes, int32_t numOfRows) {
  if (b == NULL || pBlock == NULL || pRowIndexes == NULL || numOfRows <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t numOfCols = (int32_t)taosArrayGetSize(pBlock->pDataBlock);
  if (numOfCols != b->numOfCols) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  for (int32_t i = 0; i < numOfCols; ++i) {
    SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlock->pDataBlock, i);
    if (pCol == NULL) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t code = b->cols[i].isVar ? rbAppendSelectedVar(&b->cols[i], pCol, pRowIndexes, numOfRows)
                                    : rbAppendSelectedFixed(&b->cols[i], pCol, pRowIndexes, numOfRows);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  b->rows += numOfRows;
  rbUpdateEstimate(b);
  return TSDB_CODE_SUCCESS;
}

int64_t rbRows(const SRBBuilder* b) { return b == NULL ? 0 : b->rows; }

int64_t rbEstBytes(const SRBBuilder* b) { return b == NULL ? 0 : b->estBytes; }

int32_t rbCheckpoint(SRBBuilder* b, void** ppCheckpoint) {
  if (b == NULL || ppCheckpoint == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  size_t size = sizeof(SRBCheckpoint) + sizeof(SRBColumnCheckpoint) * b->numOfCols;
  SRBCheckpoint* cp = (SRBCheckpoint*)taosMemoryCalloc(1, size);
  if (cp == NULL) {
    return terrno;
  }
  cp->rows = b->rows;
  cp->estBytes = b->estBytes;
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SRBColumn* c = &b->cols[i];
    SRBColumnCheckpoint* cc = &cp->cols[i];
    cc->metaTail = c->meta.tail;
    cc->metaUsed = c->meta.tail != NULL ? c->meta.tail->used : 0;
    cc->metaBytes = c->meta.bytes;
    cc->metaBits = c->meta.bits;
    if (c->meta.tail != NULL && (c->meta.bits & 7) != 0 && c->meta.tail->used > 0) {
      cc->metaLastByte = (uint8_t)c->meta.tail->data[c->meta.tail->used - 1];
    }
    cc->dataTail = c->data.tail;
    cc->dataUsed = c->data.tail != NULL ? c->data.tail->used : 0;
    cc->dataBytes = c->data.bytes;
  }
  *ppCheckpoint = cp;
  return TSDB_CODE_SUCCESS;
}

static void rbStreamRollback(SRBStream* s, SRBChunk* tail, int32_t used, int64_t bytes, int64_t bits) {
  if (tail == NULL) {
    rbStreamDestroy(s);
    return;
  }
  SRBChunk* p = tail->next;
  while (p != NULL) {
    SRBChunk* next = p->next;
    taosMemoryFree(p);
    p = next;
  }
  tail->next = NULL;
  tail->used = used;
  s->tail = tail;
  s->bytes = bytes;
  s->bits = bits;
  if (s->head == NULL) {
    s->head = tail;
  }
}

void rbRollback(SRBBuilder* b, void* pCheckpoint) {
  if (b == NULL || pCheckpoint == NULL) {
    return;
  }
  SRBCheckpoint* cp = (SRBCheckpoint*)pCheckpoint;
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SRBColumn* c = &b->cols[i];
    SRBColumnCheckpoint* cc = &cp->cols[i];
    rbStreamRollback(&c->meta, cc->metaTail, cc->metaUsed, cc->metaBytes, cc->metaBits);
    if (cc->metaTail != NULL && (cc->metaBits & 7) != 0 && cc->metaUsed > 0) {
      c->meta.tail->data[c->meta.tail->used - 1] = (char)cc->metaLastByte;
    }
    rbStreamRollback(&c->data, cc->dataTail, cc->dataUsed, cc->dataBytes, 0);
  }
  b->rows = cp->rows;
  b->estBytes = cp->estBytes;
}

void rbDestroyCheckpoint(void* pCheckpoint) { taosMemoryFree(pCheckpoint); }

void rbDestroy(SRBBuilder* b) {
  if (b == NULL) {
    return;
  }
  if (b->cols != NULL) {
    for (int32_t i = 0; i < b->numOfCols; ++i) {
      rbStreamDestroy(&b->cols[i].meta);
      rbStreamDestroy(&b->cols[i].data);
    }
  }
  taosMemoryFree(b->cols);
  taosMemoryFree(b->slotIds);
  taosMemoryFree(b->header);
  taosMemoryFree(b->tail);
  taosMemoryFree(b);
}

static void rbWriteHeader(SRBBuilder* b, int64_t rows, int32_t totalLen) {
  char* p = b->header;
  *(int32_t*)p = BLOCK_VERSION_1;
  p += sizeof(int32_t);
  *(int32_t*)p = totalLen;
  p += sizeof(int32_t);
  *(int32_t*)p = (int32_t)rows;
  p += sizeof(int32_t);
  *(int32_t*)p = b->numOfCols;
  p += sizeof(int32_t);
  *(uint32_t*)p = (1u << 31) | (((uint32_t)b->scanPhase & 0x3u) << 29);
  p += sizeof(uint32_t);
  *(uint64_t*)p = b->groupId;
  p += sizeof(uint64_t);

  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SRBColumn* c = &b->cols[i];
    *(int8_t*)p = c->type;
    p += sizeof(int8_t);
    *(int32_t*)p = c->bytes;
    if (IS_DECIMAL_TYPE(c->type)) {
      fillBytesForDecimalType((int32_t*)p, c->type, c->precision, c->scale);
    }
    p += sizeof(int32_t);
  }
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    *(int32_t*)p = htonl((int32_t)b->cols[i].data.bytes);
    p += sizeof(int32_t);
  }
}

static void rbWriteTail(SRBBuilder* b) {
  char* p = b->tail;
  *(bool*)p = b->blankFill;
  p += sizeof(bool);
  if (b->internal) {
    *(uint8_t*)p = b->scanFlag;
    p += sizeof(uint8_t);
    *(uint64_t*)p = b->baseGid;
    p += sizeof(uint64_t);
    for (int32_t i = 0; i < b->numOfCols; ++i) {
      *(int16_t*)p = b->slotIds[i];
      p += sizeof(int16_t);
    }
  }
}

static int32_t rbSealInternal(SRBBuilder* b, int64_t rows, SRBSealedBlock** ppSealed) {
  if (b == NULL || ppSealed == NULL || rows <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int64_t total = b->metaSize;
  int32_t numSegs = 2; /* header + tail */
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SRBColumn* c = &b->cols[i];
    int64_t metaBytes = rbColumnMetaBytes(c);
    if (!c->isVar && metaBytes != c->meta.bytes) {
      qError("%s bitmap stream length mismatch, col:%d, bits:%" PRId64 ", bytes:%" PRId64 ", expected:%" PRId64,
             __func__, i, c->meta.bits, c->meta.bytes, metaBytes);
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    total += metaBytes + c->data.bytes;
    for (SRBChunk* p = c->meta.head; p != NULL; p = p->next) numSegs++;
    for (SRBChunk* p = c->data.head; p != NULL; p = p->next) numSegs++;
  }

  if (total > INT32_MAX) {
    return TSDB_CODE_OUT_OF_BUFFER;
  }

  rbWriteHeader(b, rows, (int32_t)total);
  rbWriteTail(b);

  SRBSegment* segs = (SRBSegment*)taosMemoryCalloc(numSegs, sizeof(SRBSegment));
  if (segs == NULL) {
    return terrno;
  }
  int32_t n = 0;
  segs[n].pData = b->header;
  segs[n].len = b->headerLen;
  n++;
  for (int32_t i = 0; i < b->numOfCols; ++i) {
    SRBColumn* c = &b->cols[i];
    for (SRBChunk* p = c->meta.head; p != NULL; p = p->next) {
      segs[n].pData = p->data;
      segs[n].len = p->used;
      n++;
    }
    for (SRBChunk* p = c->data.head; p != NULL; p = p->next) {
      segs[n].pData = p->data;
      segs[n].len = p->used;
      n++;
    }
  }
  segs[n].pData = b->tail;
  segs[n].len = b->tailLen;
  n++;
  if (n != numSegs) {
    qError("%s segment count mismatch, expected:%d, actual:%d", __func__, numSegs, n);
    taosMemoryFree(segs);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  /*
   * Small payloads are compacted into one piece and the builder is released. A block built from a
   * handful of rows otherwise keeps a 16KB meta chunk and a 64KB data chunk per column alive, so a
   * stream of tiny blocks -- exactly what a grouped aggregate routed per group produces -- would
   * cost hundreds of kilobytes each. The copy is bounded by RB_COMPACT_LIMIT; large blocks keep the
   * zero-copy segment list.
   */
  char* pCompact = NULL;
  if (total > 0 && total <= RB_COMPACT_LIMIT) {
    char*       p = (char*)taosMemoryMalloc((int32_t)total);
    SRBSegment* one = p == NULL ? NULL : (SRBSegment*)taosMemoryCalloc(1, sizeof(SRBSegment));
    if (p != NULL && one != NULL) {
      char* dst = p;
      for (int32_t i = 0; i < n; ++i) {
        if (segs[i].len > 0) {
          memcpy(dst, segs[i].pData, segs[i].len);
          dst += segs[i].len;
        }
      }
      one[0].pData = p;
      one[0].len = (int32_t)total;
      taosMemoryFree(segs);
      segs = one;
      n = 1;
      numSegs = 1;
      pCompact = p;
    } else {
      taosMemoryFree(p);
      taosMemoryFree(one);
    }
  }

  /*
   * Compress the ordered payload into one LZ4 frame, feeding the segments in wire order so the raw
   * pieces are never gathered. The frame is kept only when it is actually smaller; otherwise the
   * block goes out as the raw segment list.
   */
  char*   pCompressed = NULL;
  int32_t compLen = 0;
  int64_t frameBound = (tsQueryResultCompress > 0 && pCompact == NULL) ? tsCompressFrameBound(total) : 0;
  int64_t compT0 = getenv("TSDB_FETCH_LAT") != NULL ? taosGetTimestampUs() : 0;
  if (frameBound > 0 && frameBound < INT32_MAX - 1) {
    char* out = (char*)taosMemoryMalloc(1 + (int32_t)frameBound);
    if (out != NULL) {
      void* cctx = tsCompressFrameCreate(total);
      if (cctx != NULL) {
        out[0] = 2;
        int32_t pos = 1;
        int32_t cap = 1 + (int32_t)frameBound;
        int32_t err = 0;
        for (int32_t i = 0; i < n && err == 0; ++i) {
          if (segs[i].len <= 0) {
            continue;
          }
          int32_t w = tsCompressFrameUpdate(cctx, segs[i].pData, segs[i].len, out + pos, cap - pos);
          if (w < 0) {
            err = w;
          } else {
            pos += w;
          }
        }
        if (err == 0) {
          int32_t w = tsCompressFrameEnd(cctx, out + pos, cap - pos);
          if (w < 0) {
            err = w;
          } else {
            pos += w;
          }
        }
        tsCompressFrameDestroy(cctx);
        if (err == 0 && pos < total) {
          pCompressed = out;
          compLen = pos;
        } else {
          taosMemoryFree(out);
        }
      } else {
        taosMemoryFree(out);
      }
    }
  }

  if (compT0 != 0) {
    fprintf(stderr, "SELC ts=%" PRId64 " tid=%" PRId64 " raw=%d comp=%d us=%" PRId64 "\n",
            (int64_t)taosGetTimestampUs(), (int64_t)taosGetSelfPthreadId(), (int32_t)total, compLen,
            (int64_t)(taosGetTimestampUs() - compT0));
  }
  SRBSealedBlock* sealed = (SRBSealedBlock*)taosMemoryCalloc(1, sizeof(SRBSealedBlock));
  if (sealed == NULL) {
    taosMemoryFree(pCompressed);
    taosMemoryFree(pCompact);
    taosMemoryFree(segs);
    return terrno;
  }
  sealed->pSegs = segs;
  sealed->numOfSegs = numSegs;
  sealed->totalLen = (int32_t)total;
  sealed->numOfRows = (int32_t)rows;
  sealed->numOfCols = b->numOfCols;
  sealed->pBuilder = pCompact == NULL ? b : NULL;
  sealed->pCompact = pCompact;
  if (pCompact != NULL) {
    rbDestroy(b);
  }
  if (pCompressed != NULL) {
    SRBSegment* compSegs = (SRBSegment*)taosMemoryCalloc(1, sizeof(SRBSegment));
    if (compSegs != NULL) {
      compSegs[0].pData = pCompressed;
      compSegs[0].len = compLen;
      sealed->compressed = true;
      sealed->compLen = compLen;
      sealed->pCompressed = pCompressed;
      sealed->pCompSegs = compSegs;
      sealed->numOfCompSegs = 1;
    } else {
      taosMemoryFree(pCompressed);
    }
  }
  *ppSealed = sealed;
  return TSDB_CODE_SUCCESS;
}

int32_t rbSeal(SRBBuilder* b, SRBSealedBlock** ppSealed) {
  return rbSealInternal(b, b == NULL ? 0 : b->rows, ppSealed);
}

int32_t rbSealWithRows(SRBBuilder* b, int64_t rows, SRBSealedBlock** ppSealed) {
  return rbSealInternal(b, rows, ppSealed);
}

void rbSealedCopy(const SRBSealedBlock* pSealed, char* pDst) {
  if (pSealed == NULL || pDst == NULL) {
    return;
  }
  char* p = pDst;
  for (int32_t i = 0; i < pSealed->numOfSegs; ++i) {
    if (pSealed->pSegs[i].len > 0) {
      memcpy(p, pSealed->pSegs[i].pData, pSealed->pSegs[i].len);
      p += pSealed->pSegs[i].len;
    }
  }
}

void rbSealedDestroy(SRBSealedBlock* pSealed) {
  if (pSealed == NULL) {
    return;
  }
  taosMemoryFree(pSealed->pSegs);
  taosMemoryFree(pSealed->pCompSegs);
  taosMemoryFree(pSealed->pCompressed);
  taosMemoryFree(pSealed->pCompact);
  rbDestroy(pSealed->pBuilder);
  taosMemoryFree(pSealed);
}
