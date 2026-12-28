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

#include "qwSubQPreproc.h"
#include "tcompare.h"

#define QW_SUBQ_DEDUP_SLOT_BITS      12
#define QW_SUBQ_DEDUP_NUM_SLOTS      (1u << QW_SUBQ_DEDUP_SLOT_BITS)
#define QW_SUBQ_DEDUP_MAX_KEYS       2048
#define QW_SUBQ_DEDUP_MAX_PROBES     16
#define QW_SUBQ_DEDUP_MAX_VAR_LEN    256
#define QW_SUBQ_DEDUP_VAR_ARENA_CAP  (256 * 1024)
#define QW_SUBQ_DEDUP_FLUSH_ROWS     2048

typedef struct {
  uint16_t length;  // Zero denotes an unused slot. Even empty strings include a length header.
  union {
    uint8_t  fixed[16];
    uint32_t offset;
  } key;
} SQWKeySlot;

struct SQWSubQPreproc {
  ESubQueryType type;
  bool          finiteSat;
  bool          dropNull;
  bool          stopOnNull;
  bool          negative;
  uint16_t      domainCount;
  uint64_t      domainBits[4];
  bool          passthrough;
  bool          hasNull;
  int32_t       valueRow;  // First non-NULL representative for a negative quantifier.
  int32_t       numCols;
  SColumnInfo   column;
  int32_t       numKeys;
  SQWKeySlot*   slots;
  uint8_t*      arena;
  uint32_t      arenaUsed;
  SSDataBlock*  pending;
};

int32_t qwSubQPreprocCreate(ESubQueryType type, SQWSubQPreproc** ppCtx) {
  *ppCtx = NULL;
  if (!qwSubQPreprocSupported(type)) return 0;
  SQWSubQPreproc* ctx = taosMemoryCalloc(1, sizeof(*ctx));
  if (!ctx) return terrno;
  ctx->type = type;
  ctx->finiteSat = type == E_SUB_QUERY_COLUMN_DEDUP_SAT || type == E_SUB_QUERY_COLUMN_IN_SAT_TRUE_ONLY ||
                   type == E_SUB_QUERY_COLUMN_NOT_IN_SAT_TRUE_ONLY;
  ctx->dropNull = type == E_SUB_QUERY_COLUMN_IN_TRUE_ONLY || type == E_SUB_QUERY_COLUMN_IN_SAT_TRUE_ONLY ||
                  type == E_SUB_QUERY_COLUMN_NEG_ANY_TRUE_ONLY;
  ctx->stopOnNull = type == E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY || type == E_SUB_QUERY_COLUMN_NOT_IN_SAT_TRUE_ONLY ||
                    type == E_SUB_QUERY_COLUMN_NEG_ALL_TRUE_ONLY;
  ctx->negative = type == E_SUB_QUERY_COLUMN_NEG || type == E_SUB_QUERY_COLUMN_NEG_ALL_TRUE_ONLY ||
                  type == E_SUB_QUERY_COLUMN_NEG_ANY_TRUE_ONLY;
  ctx->valueRow = -1;
  *ppCtx = ctx;
  return 0;
}

void qwSubQPreprocDestroy(SQWSubQPreproc** ppCtx) {
  SQWSubQPreproc* ctx = *ppCtx;
  if (!ctx) return;
  taosMemoryFree(ctx->slots);
  taosMemoryFree(ctx->arena);
  blockDataDestroy(ctx->pending);
  taosMemoryFreeClear(*ppCtx);
}

int32_t qwSubQPreprocFlush(SQWSubQPreproc* ctx, SSDataBlock** ppOut) {
  *ppOut = ctx->pending;
  ctx->pending = NULL;
  return 0;
}

static bool supportedColumn(const SColumnInfo* col) {
  int8_t type = col->type;
  if (type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_VARBINARY) return true;
  return (type == TSDB_DATA_TYPE_BOOL || type == TSDB_DATA_TYPE_TIMESTAMP || IS_INTEGER_TYPE(type) ||
          IS_FLOAT_TYPE(type) || IS_DECIMAL_TYPE(type)) && col->bytes == tDataTypes[type].bytes;
}

static int32_t reserveRows(SSDataBlock** ppBlock, const SSDataBlock* src, int32_t count) {
  if (!*ppBlock) {
    int32_t code = createOneDataBlock(src, false, ppBlock);
    if (code) return code;
  }
  return blockDataEnsureCapacity(*ppBlock, (*ppBlock)->info.rows + count);
}

static int32_t appendRow(SSDataBlock** ppBlock, const SSDataBlock* src, int32_t row) {
  int32_t code = reserveRows(ppBlock, src, 1);
  if (code) return code;
  return blockDataMergeNRows(*ppBlock, src, row, 1);
}

static EQWSubQPreprocAction fallBack(SQWSubQPreproc* ctx, SSDataBlock** ppOut) {
  ctx->passthrough = true;
  taosMemoryFreeClear(ctx->slots);
  taosMemoryFreeClear(ctx->arena);
  *ppOut = ctx->pending;
  ctx->pending = NULL;
  return *ppOut ? QW_SUBQ_PREPROC_EMIT_AND_PASS : QW_SUBQ_PREPROC_PASS;
}

// Return the original bytes except for signed zero. NaNs take the unmodified path.
static const char* keyBytes(const SColumnInfoData* col, int32_t row, int32_t* len) {
  static const double zero = 0.0;
  const char* data = colDataGetData(col, row);
  *len = IS_VAR_DATA_TYPE(col->info.type) ? varDataTLen(data) : col->info.bytes;
  if (col->info.type == TSDB_DATA_TYPE_FLOAT) {
    float value = GET_FLOAT_VAL(data);
    if (isnan(value)) return NULL;
    if (value == 0) return (const char*)&zero;
  } else if (col->info.type == TSDB_DATA_TYPE_DOUBLE) {
    double value = GET_DOUBLE_VAL(data);
    if (isnan(value)) return NULL;
    if (value == 0) return (const char*)&zero;
  }
  return data;
}

static uint32_t keySlot(const char* key, uint32_t len) {
  uint32_t hash = 0;
  if (len <= sizeof(hash)) {
    memcpy(&hash, key, len);
  } else {
    // Variable data can be unaligned.
    for (uint32_t i = 0; i < len; ++i) hash = (hash ^ (uint8_t)key[i]) * UINT32_C(16777619);
  }
  return (hash * UINT32_C(2654435761)) >> (32 - QW_SUBQ_DEDUP_SLOT_BITS);
}

typedef enum { KEY_SEEN, KEY_ADDED, KEY_FALLBACK } EQWKeyResult;

// Include the flat table in the total key-storage budget.
#define QW_SUBQ_ARENA_BYTES (QW_SUBQ_DEDUP_VAR_ARENA_CAP - QW_SUBQ_DEDUP_NUM_SLOTS * sizeof(SQWKeySlot))

static FORCE_INLINE void storeKey(SQWSubQPreproc* ctx, SQWKeySlot* slot, const char* key, uint32_t len, bool variable) {
  if (variable) {
    slot->key.offset = ctx->arenaUsed;
    memcpy(ctx->arena + ctx->arenaUsed, key, len);
    ctx->arenaUsed += len;
  } else {
    memcpy(slot->key.fixed, key, len);
  }
  slot->length = len;
  ++ctx->numKeys;
}

static FORCE_INLINE EQWKeyResult insertKey(SQWSubQPreproc* ctx, const char* key, uint32_t len, bool variable) {
  if (!key || (variable && len > QW_SUBQ_DEDUP_MAX_VAR_LEN)) return KEY_FALLBACK;
  uint32_t idx = keySlot(key, len);
  for (int32_t i = 0; i < QW_SUBQ_DEDUP_MAX_PROBES; ++i) {
    SQWKeySlot* slot = &ctx->slots[idx];
    if (!slot->length) {
      if (ctx->numKeys == QW_SUBQ_DEDUP_MAX_KEYS) return KEY_FALLBACK;
      if (variable && len > QW_SUBQ_ARENA_BYTES - ctx->arenaUsed) return KEY_FALLBACK;
      storeKey(ctx, slot, key, len, variable);
      return KEY_ADDED;
    }
    const uint8_t* stored = variable ? ctx->arena + slot->key.offset : slot->key.fixed;
    if (len == slot->length && memcmp(stored, key, len) == 0) return KEY_SEEN;
    idx = (idx + 1) & (QW_SUBQ_DEDUP_NUM_SLOTS - 1);
  }
  return KEY_FALLBACK;
}

// On the first block, probe with borrowed keys. Persist them only after the whole block qualifies.
static int32_t probeFirstBlock(SQWSubQPreproc* ctx, const SColumnInfoData* col, int32_t rows, bool variable,
                               int32_t* selected, int32_t* count) {
  uint16_t probeSlots[QW_SUBQ_DEDUP_NUM_SLOTS] = {0};
  uint32_t varBytes = 0;
  int32_t numKeys = 0;
  for (int32_t row = 0; row < rows; ++row) {
    if (colDataIsNull_t(col, row, variable)) {
      if (ctx->dropNull) continue;
      if (!ctx->hasNull) selected[(*count)++] = row;
      ctx->hasNull = true;
      continue;
    }
    int32_t len;
    const char* key = keyBytes(col, row, &len);
    if (!key || (variable && len > QW_SUBQ_DEDUP_MAX_VAR_LEN)) goto passthrough;
    uint32_t idx = keySlot(key, len);
    int32_t probes = 0;
    for (; probes < QW_SUBQ_DEDUP_MAX_PROBES; ++probes) {
      uint16_t entry = probeSlots[idx];
      if (!entry) {
        if (numKeys == QW_SUBQ_DEDUP_MAX_KEYS) goto passthrough;
        if (variable) {
          varBytes += len;
          if (varBytes > QW_SUBQ_ARENA_BYTES) goto passthrough;
        }
        selected[*count] = row;
        probeSlots[idx] = ++(*count);
        ++numKeys;
        break;
      }
      int32_t storedLen;
      const char* stored = keyBytes(col, selected[entry - 1], &storedLen);
      if (len == storedLen && memcmp(stored, key, len) == 0) break;
      idx = (idx + 1) & (QW_SUBQ_DEDUP_NUM_SLOTS - 1);
    }
    if (probes == QW_SUBQ_DEDUP_MAX_PROBES) goto passthrough;
  }

  ctx->slots = taosMemoryCalloc(QW_SUBQ_DEDUP_NUM_SLOTS, sizeof(*ctx->slots));
  if (!ctx->slots) return terrno;
  if (variable) {
    ctx->arena = taosMemoryMalloc(QW_SUBQ_ARENA_BYTES);
    if (!ctx->arena) return terrno;
  }
  for (uint32_t idx = 0; idx < QW_SUBQ_DEDUP_NUM_SLOTS; ++idx) {
    if (!probeSlots[idx]) continue;
    int32_t len;
    const char* key = keyBytes(col, selected[probeSlots[idx] - 1], &len);
    storeKey(ctx, &ctx->slots[idx], key, len, variable);
  }
  return 0;

passthrough:
  ctx->passthrough = true;
  return 0;
}

static int32_t processMembership(SQWSubQPreproc* ctx, const SSDataBlock* in, const SColumnInfoData* col,
                                 EQWSubQPreprocAction* action, SSDataBlock** out) {
  int32_t selected[QW_SUBQ_DEDUP_MAX_KEYS + 1];  // At most one NULL in addition to the bounded key set.
  int32_t count = 0;
  bool variable = IS_VAR_DATA_TYPE(col->info.type);
  bool int32Keys = col->info.type == TSDB_DATA_TYPE_INT || col->info.type == TSDB_DATA_TYPE_UINT;
  if (!ctx->slots) {
    int32_t code = probeFirstBlock(ctx, col, in->info.rows, variable, selected, &count);
    if (code) return code;
    if (ctx->passthrough) {
      *action = QW_SUBQ_PREPROC_PASS;
      return 0;
    }
  } else {
    for (int32_t row = 0; row < in->info.rows; ++row) {
      if (colDataIsNull_t(col, row, variable)) {
        if (ctx->dropNull) continue;
        if (!ctx->hasNull) selected[count++] = row;
        ctx->hasNull = true;
      } else {
        EQWKeyResult result;
        if (int32Keys) {
          // A constant key size lets the compiler load, hash and compare the integer in registers.
          result = insertKey(ctx, col->pData + (size_t)row * sizeof(uint32_t), sizeof(uint32_t), false);
        } else {
          int32_t len;
          const char* key = keyBytes(col, row, &len);
          result = insertKey(ctx, key, len, variable);
        }
        if (result == KEY_FALLBACK) {
          *action = fallBack(ctx, out);
          return 0;
        }
        if (result == KEY_ADDED) selected[count++] = row;
      }
    }
  }
  if (!count) return 0;
  int32_t code = reserveRows(&ctx->pending, in, count);
  if (code) return code;
  // Coalesce adjacent fixed-width selections for a single data and null-bitmap copy.
  for (int32_t i = 0; i < count;) {
    int32_t n = 1;
    if (!in->info.hasVarCol) {
      while (i + n < count && selected[i + n] == selected[i] + n) ++n;
    }
    code = blockDataMergeNRows(ctx->pending, in, selected[i], n);
    if (code) return code;
    i += n;
  }
  if (ctx->pending->info.rows >= QW_SUBQ_DEDUP_FLUSH_ROWS) {
    *action = QW_SUBQ_PREPROC_EMIT_BLOCK;
    return qwSubQPreprocFlush(ctx, out);
  }
  return 0;
}

static int32_t processFiniteDomain(SQWSubQPreproc* ctx, const SSDataBlock* in, const SColumnInfoData* col,
                                   EQWSubQPreprocAction* action, SSDataBlock** out) {
  int8_t type = col->info.type;
  if (col->info.bytes != 1 || (type != TSDB_DATA_TYPE_BOOL && type != TSDB_DATA_TYPE_TINYINT &&
                               type != TSDB_DATA_TYPE_UTINYINT)) {
    *action = fallBack(ctx, out);
    return 0;
  }
  uint16_t target = type == TSDB_DATA_TYPE_BOOL ? 2 : 256;
  for (int32_t row = 0; row < in->info.rows; ++row) {
    if (colDataIsNull_s(col, row)) {
      if (ctx->dropNull || ctx->hasNull) continue;
      ctx->hasNull = true;
    } else {
      uint8_t value = (uint8_t)col->pData[row];
      if (type == TSDB_DATA_TYPE_BOOL && value > 1) {
        *action = fallBack(ctx, out);
        return 0;
      }
      uint64_t mask = UINT64_C(1) << (value & 63);
      uint64_t* word = &ctx->domainBits[value >> 6];
      if (*word & mask) continue;
      *word |= mask;
      ++ctx->domainCount;
    }
    int32_t code = appendRow(&ctx->pending, in, row);
    if (code) return code;
    if (ctx->domainCount == target) {
      *action = QW_SUBQ_PREPROC_EARLY_STOP;
      return qwSubQPreprocFlush(ctx, out);
    }
  }
  return 0;
}

static int32_t processNegative(SQWSubQPreproc* ctx, const SSDataBlock* in, const SColumnInfoData* col,
                               EQWSubQPreprocAction* action, SSDataBlock** out) {
  for (int32_t row = 0; row < in->info.rows; ++row) {
    if (colDataIsNull_s(col, row)) {
      if (ctx->dropNull) continue;
      if (!ctx->hasNull) {
        int32_t code = appendRow(&ctx->pending, in, row);
        if (code) return code;
        ctx->hasNull = true;
      }
      continue;
    }
    int32_t len;
    const char* key = col->pData ? keyBytes(col, row, &len) : NULL;
    if (!key) {
      *action = fallBack(ctx, out);
      return 0;
    }
    if (ctx->valueRow < 0) {
      int32_t code = appendRow(&ctx->pending, in, row);
      if (code) return code;
      ctx->valueRow = ctx->pending->info.rows - 1;
      continue;
    }
    int32_t firstLen;
    const char* first = keyBytes(taosArrayGet(ctx->pending->pDataBlock, 0), ctx->valueRow, &firstLen);
    if (firstLen == len && memcmp(first, key, len) == 0) continue;
    // Nearby nonidentical floats may collapse in the consumer hash (including after promotion).
    if ((col->info.type == TSDB_DATA_TYPE_FLOAT && compareFloatVal(first, key) == 0) ||
        (col->info.type == TSDB_DATA_TYPE_DOUBLE && compareDoubleVal(first, key) == 0)) {
      *action = fallBack(ctx, out);
      return 0;
    }
    int32_t code = appendRow(out, ctx->pending, ctx->valueRow);
    if (!code) code = appendRow(out, in, row);
    if (code) return code;
    blockDataDestroy(ctx->pending);
    ctx->pending = NULL;
    *action = QW_SUBQ_PREPROC_EARLY_STOP;
    return 0;
  }
  return 0;
}

int32_t qwSubQPreprocProcess(SQWSubQPreproc* ctx, const SSDataBlock* in, EQWSubQPreprocAction* action,
                             SSDataBlock** out, bool* ownOut) {
  *out = NULL;
  *ownOut = false;
  *action = QW_SUBQ_PREPROC_SKIP;
  if (!in || in->info.rows <= 0) return 0;
  if (ctx->passthrough && !ctx->stopOnNull) {
    *action = QW_SUBQ_PREPROC_PASS;
    return 0;
  }
  int32_t code = 0;
  if (ctx->type == E_SUB_QUERY_ROWNUM) {
    code = appendRow(out, in, 0);
    *action = QW_SUBQ_PREPROC_EARLY_STOP;
  } else {
    int32_t ncols = taosArrayGetSize(in->pDataBlock);
    const SColumnInfoData* col = ncols ? taosArrayGet(in->pDataBlock, 0) : NULL;
    // All-NULL strings have offsets and no payload. The row copier reads only their NULL offsets.
    if (!col || (!col->pData && (!IS_VAR_DATA_TYPE(col->info.type) || !col->hasNull || !col->varmeta.offset)) ||
        !supportedColumn(&col->info) || in->info.rows > INT32_MAX ||
        (ctx->numCols && (ctx->numCols != ncols || ctx->column.type != col->info.type ||
                          ctx->column.bytes != col->info.bytes || ctx->column.scale != col->info.scale))) {
      *action = fallBack(ctx, out);
    } else {
      ctx->numCols = ncols;
      ctx->column = col->info;
      // Check before both hash fallback and passthrough. A NULL witness alone rejects every
      // positive NOT IN / = ALL row, including when previous blocks have already reached the sink.
      if (ctx->stopOnNull && col->hasNull) {
        for (int32_t row = 0; row < in->info.rows; ++row) {
          if (colDataIsNull_s(col, row)) {
            code = appendRow(out, in, row);
            if (!code) {
              blockDataDestroy(ctx->pending);
              ctx->pending = NULL;
              *action = QW_SUBQ_PREPROC_EARLY_STOP;
            }
            goto done;
          }
        }
      }
      if (ctx->passthrough) {
        *action = QW_SUBQ_PREPROC_PASS;
      } else if (ctx->finiteSat) {
        code = processFiniteDomain(ctx, in, col, action, out);
      } else if (ctx->negative) {
        code = processNegative(ctx, in, col, action, out);
      } else {
        code = processMembership(ctx, in, col, action, out);
      }
    }
  }
done:
  if (code) {
    blockDataDestroy(*out);
    *out = NULL;
  }
  *ownOut = *out != NULL;
  return code;
}
