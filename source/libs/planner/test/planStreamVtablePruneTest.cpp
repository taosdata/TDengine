/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as distributed by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
 * for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include "planInt.h"
#include "tglobal.h"

// Unit-level decision matrix only. The real pruning effect on the scan column
// list is exercised end-to-end by
// test/cases/18-StreamProcessing/02-Stream/test_stream_vtable_agg_optimize.py
// with streamVtableScanPrune on and off.
TEST(PlanStreamVtableScanPruneTest, DecisionMatrix) {
  int32_t saved = tsStreamVtableScanPrune;

  // Off by default: every stream scan keeps the full column layout.
  tsStreamVtableScanPrune = 0;
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(true, false, false, false, false));
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(false, true, false, false, false));

  tsStreamVtableScanPrune = 1;
  EXPECT_TRUE(planStreamVtableScanPruneEnabled(true, false, false, false, false));
  EXPECT_TRUE(planStreamVtableScanPruneEnabled(false, true, false, false, false));
  // Ordinary queries never take the stream pruning path.
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(false, false, false, false, false));
  // TIME_ALIGN rows are built in schema order; topics and external refs keep
  // the old layout.
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(true, false, true, false, false));
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(false, true, false, true, false));
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(true, false, false, true, false));
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(true, false, false, false, true));
  EXPECT_FALSE(planStreamVtableScanPruneEnabled(false, true, false, false, true));

  tsStreamVtableScanPrune = saved;
}

extern "C" int32_t planTestPruneStreamVtableRealScanCols(SPlanContext* plan, SVirtualTableNode* pVirtualTable,
                                                         SVirtualScanLogicNode* pVtableScan, SLogicNode* pRealTableScan);

namespace {
SNode* makePruneTestCol(col_id_t id, const char* name, int8_t type, int32_t bytes) {
  SColumnNode* pCol = nullptr;
  EXPECT_EQ(0, nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol));
  pCol->colId = id;
  pCol->node.resType.type = type;
  pCol->node.resType.bytes = bytes;
  tstrncpy(pCol->colName, name, sizeof(pCol->colName));
  return (SNode*)pCol;
}
}  // namespace

TEST(PlanStreamVtableScanPruneTest, PrunesRealScanToReferencedColumnsAndTs) {
  STableMeta* meta = (STableMeta*)taosMemoryCalloc(1, sizeof(STableMeta) + 4 * sizeof(SSchema));
  ASSERT_NE(nullptr, meta);
  meta->tableInfo.numOfColumns = 4;
  const char*    names[4] = {"ts", "c1", "c2", "c3"};
  const col_id_t ids[4] = {PRIMARYKEY_TIMESTAMP_COL_ID, 2, 3, 4};
  for (int i = 0; i < 4; ++i) {
    meta->schema[i].colId = ids[i];
    meta->schema[i].type = (i == 0) ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_INT;
    meta->schema[i].bytes = (i == 0) ? 8 : 4;
    tstrncpy(meta->schema[i].name, names[i], sizeof(meta->schema[i].name));
  }
  SVirtualTableNode vt{};
  tstrncpy(vt.table.dbName, "db", sizeof(vt.table.dbName));
  tstrncpy(vt.table.tableName, "vst", sizeof(vt.table.tableName));
  tstrncpy(vt.table.tableAlias, "vst", sizeof(vt.table.tableAlias));
  vt.pMeta = meta;
  SPlanContext plan{};

  auto appendFullScan = [&](SScanLogicNode* pScan) {
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ(0, nodesListMakeStrictAppend(&pScan->pScanCols,
                   makePruneTestCol(ids[i], names[i], meta->schema[i].type, meta->schema[i].bytes)));
    }
  };

  // No referenced data columns (the scanAllCols case): the real scan keeps ts only.
  {
    SVirtualScanLogicNode vs{};
    SScanLogicNode        real{};
    appendFullScan(&real);
    ASSERT_EQ(0, planTestPruneStreamVtableRealScanCols(&plan, &vt, &vs, (SLogicNode*)&real));
    ASSERT_EQ(1, LIST_LENGTH(real.pScanCols));
    EXPECT_EQ(PRIMARYKEY_TIMESTAMP_COL_ID, ((SColumnNode*)nodesListGetNode(real.pScanCols, 0))->colId);
    ASSERT_EQ(1, LIST_LENGTH(vs.pScanCols));
    EXPECT_EQ(PRIMARYKEY_TIMESTAMP_COL_ID, ((SColumnNode*)nodesListGetNode(vs.pScanCols, 0))->colId);
    nodesDestroyList(real.pScanCols);
    nodesDestroyList(vs.pScanCols);
  }

  // One referenced data column: the real scan keeps ts + c2 (sorted), drops c1/c3.
  {
    SVirtualScanLogicNode vs{};
    ASSERT_EQ(0, nodesListMakeStrictAppend(&vs.pScanCols, makePruneTestCol(3, "c2", TSDB_DATA_TYPE_INT, 4)));
    SScanLogicNode real{};
    appendFullScan(&real);
    ASSERT_EQ(0, planTestPruneStreamVtableRealScanCols(&plan, &vt, &vs, (SLogicNode*)&real));
    ASSERT_EQ(2, LIST_LENGTH(real.pScanCols));
    EXPECT_EQ(PRIMARYKEY_TIMESTAMP_COL_ID, ((SColumnNode*)nodesListGetNode(real.pScanCols, 0))->colId);
    EXPECT_EQ(3, ((SColumnNode*)nodesListGetNode(real.pScanCols, 1))->colId);
    ASSERT_EQ(2, LIST_LENGTH(vs.pScanCols));
    EXPECT_EQ(PRIMARYKEY_TIMESTAMP_COL_ID, ((SColumnNode*)nodesListGetNode(vs.pScanCols, 0))->colId);
    EXPECT_EQ(3, ((SColumnNode*)nodesListGetNode(vs.pScanCols, 1))->colId);
    nodesDestroyList(real.pScanCols);
    nodesDestroyList(vs.pScanCols);
  }

  // Unknown referenced column fails before touching the real scan list.
  {
    SVirtualScanLogicNode vs{};
    ASSERT_EQ(0, nodesListMakeStrictAppend(&vs.pScanCols, makePruneTestCol(99, "c99", TSDB_DATA_TYPE_INT, 4)));
    SScanLogicNode real{};
    appendFullScan(&real);
    EXPECT_EQ(TSDB_CODE_PAR_INVALID_COLUMN,
              planTestPruneStreamVtableRealScanCols(&plan, &vt, &vs, (SLogicNode*)&real));
    EXPECT_EQ(4, LIST_LENGTH(real.pScanCols));
    nodesDestroyList(real.pScanCols);
    nodesDestroyList(vs.pScanCols);
  }

  taosMemoryFree(meta);
}
