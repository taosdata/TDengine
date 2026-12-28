/*
 * Copyright (c) 2021 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef _TD_RESULT_BLOCK_BUILDER_H_
#define _TD_RESULT_BLOCK_BUILDER_H_

#include "tdatablock.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Incremental result block builder.
 *
 * The logical payload is one ordinary serialized block (the same bytes blockEncode would produce),
 * but it is stored as one append-only stream per column: a meta stream (null bitmap for fixed
 * columns, row offsets for variable ones) and a data stream. Each stream owns a chain of memory
 * chunks and appends in place, so the number of pieces is tied to chunk growth, not to the number
 * of puts. A sealed block exposes the ordered list of pieces that, concatenated, form the exact
 * serialized payload.
 */

typedef struct SRBBuilder SRBBuilder;

typedef struct SRBSegment {
  const char* pData;
  int32_t     len;
} SRBSegment;

typedef struct SRBSealedBlock {
  SRBSegment* pSegs;
  int32_t     numOfSegs;
  int32_t     totalLen;   /* bytes of the uncompressed serialized block */
  int32_t     numOfRows;
  int32_t     numOfCols;
  SRBBuilder* pBuilder;   /* owns every chunk referenced by pSegs */
  /* The same payload as one LZ4 frame (indicator 2), used only when it is smaller than totalLen. */
  bool        compressed;
  int32_t     compLen;    /* indicator byte + frame bytes */
  char*       pCompressed;
  SRBSegment* pCompSegs;
  int32_t     numOfCompSegs;
  char*       pCompact;   /* small payloads are copied into one piece and the builder is released */
} SRBSealedBlock;

/* True when pBlock can be appended to the same result block as the builder's first block. */
bool rbBlockCompatible(const SRBBuilder* pBuilder, const SSDataBlock* pBlock);

/* Start a result block from pFirst. `internal` selects blockEncodeInternal's tail layout. */
int32_t rbCreate(const SSDataBlock* pFirst, bool internal, SRBBuilder** ppBuilder);

/* Same, but only the first numOfCols columns of pFirst become the serialized layout
 * (numOfCols <= 0 or more than the block has keeps every column). A sink uses this to publish
 * the plan's output slots while the producing operator's blocks carry reserved tail columns. */
int32_t rbCreateWithCols(const SSDataBlock* pFirst, bool internal, int32_t numOfCols, SRBBuilder** ppBuilder);

/* Encode the rows of pBlock into the builder's per-column streams. */
int32_t rbAppend(SRBBuilder* pBuilder, const SSDataBlock* pBlock);

/* Encode one column's rows. The caller owns the column's ordering: different columns may be
 * appended by different threads, but a single column must stay in one order. */
int32_t rbAppendOneColumn(SRBBuilder* pBuilder, int32_t col, const SSDataBlock* pBlock);

/* Encode the selected rows of pBlock (row indexes into pBlock). Used by routed sinks that split one
 * input block across several output streams. */
int32_t rbAppendSelectedRows(SRBBuilder* pBuilder, const SSDataBlock* pBlock, const int32_t* pRowIndexes,
                             int32_t numOfRows);

/* Save/restore the append positions. Both are O(columns); no payload is copied. */
int32_t rbCheckpoint(SRBBuilder* pBuilder, void** ppCheckpoint);
void    rbRollback(SRBBuilder* pBuilder, void* pCheckpoint);
void    rbDestroyCheckpoint(void* pCheckpoint);

int64_t rbRows(const SRBBuilder* pBuilder);
int64_t rbEstBytes(const SRBBuilder* pBuilder);

/* Finalize the header/tail and produce the ordered segment list. The builder is consumed on
 * success; on failure the caller still owns it and must destroy it (or retry). */
int32_t rbSeal(SRBBuilder* pBuilder, SRBSealedBlock** ppSealed);

/* Same, with the total row count supplied by the caller (the column workers do not update the
 * builder's row counter themselves). */
int32_t rbSealWithRows(SRBBuilder* pBuilder, int64_t rows, SRBSealedBlock** ppSealed);

void rbSealedDestroy(SRBSealedBlock* pSealed);

/* Copy the sealed payload into a contiguous destination (the caller's response buffer). */
void rbSealedCopy(const SRBSealedBlock* pSealed, char* pDst);

/* Free a builder that was never sealed. */
void rbDestroy(SRBBuilder* pBuilder);

#ifdef __cplusplus
}
#endif

#endif
