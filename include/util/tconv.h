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

#ifndef TDENGINE_TCONV_H
#define TDENGINE_TCONV_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

//bool    taosValidateEncodec(const char *encodec);
//int32_t taosUcs4len(TdUcs4 *ucs4);
void*   taosConvInit(const char* charset);
// Destroys the process-wide converter cache. Shutdown-only: stop new
// conversions and wait for all conversion users and owners of contexts returned
// by taosConvInit before calling this function. All returned contexts become
// invalid after it returns.
void    taosConvDestroy();

#ifdef BUILD_TEST_SEAM
// Number of converter slot arrays currently resident. Test-only: lets the LRU
// tests observe that eviction actually happened.
int32_t taosConvOpenPoolCount(void);
int32_t taosConvEntryCount(void);
#endif

//int32_t taosUcs4ToMbs(TdUcs4 *ucs4, int32_t ucs4_max_len, char *mbs, void* charsetCxt);
//bool    taosMbsToUcs4(const char *mbs, size_t mbs_len, TdUcs4 *ucs4, int32_t ucs4_max_len, int32_t *len, void* charsetCxt);
//int32_t taosUcs4Compare(TdUcs4 *f1_ucs4, TdUcs4 *f2_ucs4, int32_t bytes);
//int32_t taosUcs4Copy(TdUcs4 *target_ucs4, TdUcs4 *source_ucs4, int32_t len_ucs4);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_TCONV_H
