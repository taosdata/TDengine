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

#ifndef _TD_MND_DUMP_H_
#define _TD_MND_DUMP_H_

#include "mndDef.h"
#include "sdb.h"
#include "tjson.h"

#ifdef __cplusplus
extern "C" {
#endif

// Internal helpers for sdb.json field mapping and offline split validation.
// Keep field mapping declarations in sync with mndDump.c when adding a table type.
ESdbType sdbTypeFromName(const char *name);
bool     isOverlayType(ESdbType t);
int32_t mndValidateOfflineWalBoundary(int64_t snapshot, int64_t first, int64_t last, int64_t committed);
int32_t mndValidateOfflineSnapshotBoundary(int64_t apply, int64_t last, int64_t committed, int64_t walSnapshot);
int32_t mndBuildOfflineSplitVgroups(const SVgObj *source, int32_t firstId, SVgObj *left, SVgObj *right);
int32_t mndValidateOfflineVgroupRanges(const SDbObj *db, const SVgObj *groups, int32_t count);

void overlayDnode(SDnodeObj *p, SJson *f);
void overlayVgroup(SVgObj *p, SJson *f);
void overlayCluster(SClusterObj *p, SJson *f);
void overlayDb(SDbObj *p, SJson *f);
void overlayConfig(SConfigObj *p, SJson *f);
void overlayCompact(SCompactObj *p, SJson *f);
void overlayArbGroup(SArbGroup *p, SJson *f);
int32_t mndValidateSdbRecords(SSdb *pSdb, SJson *records, int32_t *minimumFileVersion);

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_DUMP_H_*/
