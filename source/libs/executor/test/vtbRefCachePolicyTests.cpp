/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

#include "gtest/gtest.h"

#include "taoserror.h"

// vtbRefMetaCodeMeansTableGone() and vtbRefVerdictCacheable() are the file-local
// policy of the ins_virtual_tables_referencing scan cache in sysscanoperator.c,
// kept non-static precisely so this test can pin them down. Driving them
// directly is the only deterministic way to assert "a transient failure never
// enters the scan-level cache": the real read failures they classify cannot be
// injected from a system test without adding a fault hook to the product.
extern "C" bool vtbRefMetaCodeMeansTableGone(int32_t code);
extern "C" bool vtbRefVerdictCacheable(int32_t errCode);

namespace {

// The meta readers map only TSDB_CODE_NOT_FOUND onto PAR_TABLE_NOT_EXIST and
// return every other error unchanged (metaQuery.c:94/117/219/286/311), so these
// two are the only codes that authoritatively mean "no such table here".
TEST(VtbRefCachePolicy, AuthoritativeNotFoundMeansTableGone) {
  EXPECT_TRUE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_PAR_TABLE_NOT_EXIST));
  EXPECT_TRUE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_TDB_TABLE_NOT_EXIST));
}

// Everything a reader, an allocator or the RPC layer can fail with must NOT be
// read as "the table is gone" -- otherwise one transient hiccup would be
// replayed as a scan-long verdict for every later child of the same vstable.
TEST(VtbRefCachePolicy, TransientFailuresDoNotMeanTableGone) {
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_SUCCESS));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_OUT_OF_MEMORY));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_SCH_TIMEOUT_ERROR));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_RPC_TIMEOUT));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_RPC_NETWORK_ERROR));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_RPC_NETWORK_UNAVAIL));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_INVALID_MSG));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_CTG_INTERNAL_ERROR));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_TSC_INVALID_VALUE));
  EXPECT_FALSE(vtbRefMetaCodeMeansTableGone(TSDB_CODE_MND_DB_NOT_EXIST));
}

// A usable schema, an authoritative not-found and a permanent verdict about the
// table's shape are the only answers worth sharing for the rest of the statement.
TEST(VtbRefCachePolicy, SuccessAndAuthoritativeVerdictsAreCacheable) {
  EXPECT_TRUE(vtbRefVerdictCacheable(TSDB_CODE_SUCCESS));
  EXPECT_TRUE(vtbRefVerdictCacheable(TSDB_CODE_TDB_TABLE_NOT_EXIST));
  EXPECT_TRUE(vtbRefVerdictCacheable(TSDB_CODE_PAR_TABLE_NOT_EXIST));
  // an entry type this validator cannot follow stays true for the statement
  EXPECT_TRUE(vtbRefVerdictCacheable(TSDB_CODE_PAR_INVALID_REF_COLUMN));
}

// The actual P2: a transient local read or schema-build failure must stay
// call-owned so that only the ref at hand fails and the next child re-reads.
TEST(VtbRefCachePolicy, TransientFailuresAreNotCacheable) {
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_OUT_OF_MEMORY));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_SCH_TIMEOUT_ERROR));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_RPC_TIMEOUT));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_RPC_NETWORK_ERROR));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_RPC_NETWORK_UNAVAIL));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_INVALID_MSG));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_CTG_INTERNAL_ERROR));
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_TSC_INVALID_VALUE));
  // a dropped database is a different verdict and is cached elsewhere, under its
  // own message-shape rules (see vtbRefFailFromEntry)
  EXPECT_FALSE(vtbRefVerdictCacheable(TSDB_CODE_MND_DB_NOT_EXIST));
}

// The two predicates must agree: whatever is "gone" is shareable, so a code can
// never be classified as authoritative and non-cacheable at the same time.
TEST(VtbRefCachePolicy, GoneImpliesCacheable) {
  const int32_t codes[] = {TSDB_CODE_SUCCESS,
                           TSDB_CODE_PAR_TABLE_NOT_EXIST,
                           TSDB_CODE_TDB_TABLE_NOT_EXIST,
                           TSDB_CODE_PAR_INVALID_REF_COLUMN,
                           TSDB_CODE_OUT_OF_MEMORY,
                           TSDB_CODE_SCH_TIMEOUT_ERROR,
                           TSDB_CODE_RPC_TIMEOUT,
                           TSDB_CODE_RPC_NETWORK_ERROR,
                           TSDB_CODE_INVALID_MSG,
                           TSDB_CODE_MND_DB_NOT_EXIST};
  for (int32_t code : codes) {
    if (vtbRefMetaCodeMeansTableGone(code)) {
      EXPECT_TRUE(vtbRefVerdictCacheable(code)) << "code " << code;
    }
  }
}

}  // namespace
