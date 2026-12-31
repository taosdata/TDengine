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

#ifndef _TD_COMMON_TOKEN_H_
#define _TD_COMMON_TOKEN_H_

#include "taos_lemon_token.h"

/* Lemon assigns terminal ids from 1. These tokenizer-only ids must stay above
 * every lemon terminal; otherwise keywords such as STRICT alias TK_NK_ILLEGAL. */
#define TK_NK_SPACE   700
#define TK_NK_COMMENT 701
#define TK_NK_ILLEGAL 702
// #define TK_NK_HEX           703  // hex number  0x123
#define TK_NK_OCT 704  // oct number
// #define TK_NK_BIN           705  // bin format data 0b111
#define TK_BATCH_SCAN          706
#define TK_NO_BATCH_SCAN       707
#define TK_SORT_FOR_GROUP      708
#define TK_PARTITION_FIRST     709
#define TK_PARA_TABLES_SORT    710
#define TK_SMALLDATA_TS_SORT   711
#define TK_HASH_JOIN           712
#define TK_SKIP_TSMA           713
#define TK_SKIP_TSMA           713
#define TK_WIN_OPTIMIZE_BATCH  714
#define TK_WIN_OPTIMIZE_SINGLE 715
#define TK_SMALLDATA_SCAN_SORT 716
#define TK_MERGE_JOIN          717
#define TK_JOIN_ALGO           718
#define TK_PARA_CONTROL         719

#if defined(TK_STAR) && (TK_STAR >= TK_NK_SPACE || TK_STATEMENT >= TK_NK_SPACE || TK_STRICT >= TK_NK_SPACE || \
                         TK_STRING >= TK_NK_SPACE || TK_TIMES >= TK_NK_SPACE || TK_VARIABLE >= TK_NK_SPACE)
#error "lemon token ids collided with tokenizer special tokens; raise TK_NK_SPACE"
#endif

#define TK_NK_NIL 65535

#endif /*_TD_COMMON_TOKEN_H_*/
