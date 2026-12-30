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

#include <gtest/gtest.h>
#include "../../test/scopedTempDir.h"
#include "catalogInt.h"
#include "mockCatalogService.h"
extern "C" {
#include "parInsertUtil.h"
#include "tdataformat.h"
}
#include "parToken.h"
#include "parTestUtil.h"
#include "parUtil.h"
#include "parser.h"

using namespace std;

namespace ParserTest {

// syntax:
// INSERT INTO
//   tb_name
//       [USING stb_name [(tag1_name, ...)] TAGS (tag1_value, ...)]
//       [(field1_name, ...)]
//       VALUES (field1_value, ...) [(field1_value2, ...) ...] | FILE csv_file_path
//   [...];
class ParserInsertTest : public ParserDdlTest {};

// INSERT INTO tb_name [(field1_name, ...)] VALUES (field1_value, ...)
TEST_F(ParserInsertTest, singleTableSingleRowTest) {
  useDb("root", "test");

  run("INSERT INTO t1 VALUES (now, 1, 'beijing', 3, 4, 5)");

  run("INSERT INTO t1 (ts, c1, c2, c3, c4, c5) VALUES (now, 1, 'beijing', 3, 4, 5)");
}

// MOD is a keyword for the infix remainder operator, but sql.y declares
// "%fallback NK_ID MOD" so existing tables named mod remain usable. The INSERT
// pre-parser re-tokenizes the table name; verify it accepts the keyword token.
// Use run() rather than runParseOnly(): INSERT ... VALUES is handled by parseInsertSql().
TEST_F(ParserInsertTest, keywordModTableNameTest) {
  useDb("root", "test");

  run("INSERT INTO mod VALUES (now, 1, 'beijing', 3, 4, 5)");
}

// INSERT INTO tb_name VALUES (field1_value, ...)(field1_value, ...)
TEST_F(ParserInsertTest, singleTableMultiRowTest) {
  useDb("root", "test");

  run("INSERT INTO t1 VALUES (now, 1, 'beijing', 3, 4, 5)"
      "(now+1s, 2, 'shanghai', 6, 7, 8)"
      "(now+2s, 3, 'guangzhou', 9, 10, 11)");
}

// INSERT INTO tb1_name VALUES (field1_value, ...) tb2_name VALUES (field1_value, ...)
TEST_F(ParserInsertTest, multiTableSingleRowTest) {
  useDb("root", "test");

  run("INSERT INTO st1s1 VALUES (now, 1, 'beijing') st1s2 VALUES (now, 10, '131028')");
}

// INSERT INTO tb1_name VALUES (field1_value, ...) tb2_name VALUES (field1_value, ...)
TEST_F(ParserInsertTest, multiTableMultiRowTest) {
  useDb("root", "test");

  run("INSERT INTO "
      "st1s1 VALUES (now, 1, 'beijing')(now+1s, 2, 'shanghai')(now+2s, 3, 'guangzhou') "
      "st1s2 VALUES (now, 10, '131028')(now+1s, 20, '132028')");
}

// INSERT INTO
//    tb1_name USING st1_name [(tag1_name, ...)] TAGS (tag1_value, ...) VALUES (field1_value, ...)
//    tb2_name USING st2_name [(tag1_name, ...)] TAGS (tag1_value, ...) VALUES (field1_value, ...)
TEST_F(ParserInsertTest, autoCreateTableTest) {
  useDb("root", "test");

  run("INSERT INTO st1s1 USING st1 TAGS(1, 'wxy', now) "
      "VALUES (now, 1, 'beijing')(now+1s, 2, 'shanghai')(now+2s, 3, 'guangzhou')");

  run("INSERT INTO st1s1 USING st1 (tag1, tag2) TAGS(1, 'wxy') (ts, c1, c2) "
      "VALUES (now, 1, 'beijing')(now+1s, 2, 'shanghai')(now+2s, 3, 'guangzhou')");

  run("INSERT INTO st1s1 (ts, c1, c2) USING st1 (tag1, tag2) TAGS(1, 'wxy') "
      "VALUES (now, 1, 'beijing')(now+1s, 2, 'shanghai')(now+2s, 3, 'guangzhou')");

  run("INSERT INTO "
      "st1s1 USING st1 (tag1, tag2) TAGS(1, 'wxy') (ts, c1, c2) VALUES (now, 1, 'beijing') "
      "st1s2 (ts, c1, c2) USING st1 TAGS(2, 'abc', now) VALUES (now+1s, 2, 'shanghai')");
}

TEST_F(ParserInsertTest, binaryLiteralTagValues) {
  auto parseTag = [](const string& text, int8_t type, int32_t bytes, vector<uint8_t>* value, int64_t* number) {
    SSchema schema = {};
    schema.type = type;
    schema.bytes = bytes;
    schema.colId = 2;
    strcpy(schema.name, "tag");
    char msgText[256] = {};
    SMsgBuf msg = {sizeof(msgText), msgText};
    char tokenBuf[TSDB_MAX_BYTES_PER_ROW] = {};
    int32_t pos = 0;
    SToken token = tStrGetToken(text.c_str(), &pos, true, nullptr);
    const char* end = text.c_str() + pos;
    SArray* tags = taosArrayInit(1, sizeof(STagVal));
    if (tags == nullptr) return terrno;
    int32_t code = checkAndTrimValue(&token, tokenBuf, &msg, type);
    if (code == TSDB_CODE_SUCCESS) {
      code = parseTagValue(&msg, &end, TSDB_TIME_PRECISION_MILLI, &schema, &token, nullptr, tags, nullptr, nullptr,
                           nullptr, false);
    }
    if (code == TSDB_CODE_SUCCESS && taosArrayGetSize(tags) == 1) {
      STagVal* tag = static_cast<STagVal*>(taosArrayGet(tags, 0));
      if (IS_VAR_DATA_TYPE(type)) {
        value->assign(tag->pData, tag->pData + tag->nData);
        taosMemoryFree(tag->pData);
      } else {
        *number = tag->i64;
      }
    }
    taosArrayDestroy(tags);
    return code;
  };

  vector<uint8_t> value;
  int64_t number = 0;
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("x'000100ff'", TSDB_DATA_TYPE_VARBINARY, 6, &value, &number));
  EXPECT_EQ((vector<uint8_t>{0, 1, 0, 255}), value);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("0x004100", TSDB_DATA_TYPE_BINARY, 5, &value, &number));
  EXPECT_EQ((vector<uint8_t>{0, 65, 0}), value);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("x'410042'", TSDB_DATA_TYPE_NCHAR, 14, &value, &number));
  EXPECT_EQ((vector<uint8_t>{65, 0, 0, 0, 0, 0, 0, 0, 66, 0, 0, 0}), value);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("b''", TSDB_DATA_TYPE_VARBINARY, 2, &value, &number));
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("'\\x0100'", TSDB_DATA_TYPE_VARBINARY, 4, &value, &number));
  EXPECT_EQ((vector<uint8_t>{1, 0}), value);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("x'000000000000000001'", TSDB_DATA_TYPE_BIGINT, 8, &value, &number));
  EXPECT_EQ(1, number);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("x'ffffffffffffffff'", TSDB_DATA_TYPE_UBIGINT, 8, &value, &number));
  EXPECT_EQ(UINT64_MAX, static_cast<uint64_t>(number));
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("-x'01'", TSDB_DATA_TYPE_BIGINT, 8, &value, &number));
  EXPECT_EQ(-1, number);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("b''", TSDB_DATA_TYPE_BOOL, 1, &value, &number));
  EXPECT_EQ(0, number);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("b'1'", TSDB_DATA_TYPE_BOOL, 1, &value, &number));
  EXPECT_EQ(1, number);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("0x0100", TSDB_DATA_TYPE_TIMESTAMP, 8, &value, &number));
  EXPECT_EQ(256, number);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("x'0100'", TSDB_DATA_TYPE_FLOAT, 4, &value, &number));
  float floatValue = 0;
  memcpy(&floatValue, &number, sizeof(floatValue));
  EXPECT_FLOAT_EQ(256, floatValue);
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag("- x'41'", TSDB_DATA_TYPE_BINARY, 8, &value, &number));
  EXPECT_EQ((vector<uint8_t>{'-', '6', '5'}), value);
  EXPECT_EQ(TSDB_CODE_TSC_VALUE_OUT_OF_RANGE,
            parseTag("x'010000000000000000'", TSDB_DATA_TYPE_BIGINT, 8, &value, &number));
  EXPECT_EQ(TSDB_CODE_TSC_VALUE_OUT_OF_RANGE,
            parseTag("-x'8000000000000001'", TSDB_DATA_TYPE_BIGINT, 8, &value, &number));
  EXPECT_EQ(TSDB_CODE_PAR_VALUE_TOO_LONG, parseTag("x'000100ff'", TSDB_DATA_TYPE_VARBINARY, 5, &value, &number));
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, parseTag("x'ff'", TSDB_DATA_TYPE_BINARY, 8, &value, &number));
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, parseTag("x'ff'", TSDB_DATA_TYPE_NCHAR, 8, &value, &number));
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, parseTag("'\xff'", TSDB_DATA_TYPE_NCHAR, 8, &value, &number));
  EXPECT_EQ(TSDB_CODE_CHARSET_CONVERT_ERROR, parseTag("'\xc3'", TSDB_DATA_TYPE_NCHAR, 8, &value, &number));
  string maxLiteral = "x'" + string(65517 * 2, '0') + "'";
  EXPECT_EQ(TSDB_CODE_SUCCESS, parseTag(maxLiteral, TSDB_DATA_TYPE_VARBINARY, 65519, &value, &number));
  EXPECT_EQ(65517, value.size());
  maxLiteral.insert(2, "00");
  EXPECT_EQ(TSDB_CODE_PAR_VALUE_TOO_LONG, parseTag(maxLiteral, TSDB_DATA_TYPE_VARBINARY, 65519, &value, &number));
}

TEST_F(ParserInsertTest, binaryLiteralWrites) {
  useDb("root", "test");
  g_mockCatalogService->createTableBuilder("test", "literal_st", TSDB_SUPER_TABLE, 6, 3)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("i", TSDB_DATA_TYPE_BIGINT)
      .addColumn("v", TSDB_DATA_TYPE_VARBINARY, 6)
      .addColumn("s", TSDB_DATA_TYPE_BINARY, 10)
      .addColumn("n", TSDB_DATA_TYPE_NCHAR, 14)
      .addColumn("b", TSDB_DATA_TYPE_BLOB, TSDB_MAX_BLOB_LEN)
      .addTag("ti", TSDB_DATA_TYPE_BIGINT)
      .addTag("tv", TSDB_DATA_TYPE_VARBINARY, 6)
      .addTag("tn", TSDB_DATA_TYPE_NCHAR, 14)
      .done();
  g_mockCatalogService->createSubTable("test", "literal_st", "literal_child", 2);

  int insertChecks = 0;
  setCheckDdlFunc([&](const SQuery* query, ParserStage) {
    ++insertChecks;
    ASSERT_EQ(nodeType(query->pRoot), QUERY_NODE_VNODE_MODIFY_STMT);
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_NE(stmt->pDataBlocks, nullptr);
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    ASSERT_GE(block->size, sizeof(SSubmitReq2Msg));
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SSubmitReq2Msg), block->size - sizeof(SSubmitReq2Msg));
    SSubmitReq2 req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSubmitReq(&decoder, &req, nullptr));
    ASSERT_EQ(1, taosArrayGetSize(req.aSubmitTbData));
    auto* table = (SSubmitTbData*)taosArrayGet(req.aSubmitTbData, 0);
    ASSERT_EQ(1, taosArrayGetSize(table->aRowP));
    SRow* row = (SRow*)taosArrayGetP(table->aRowP, 0);
    auto* tableEntry = (STableDataCxt**)taosHashIterate(stmt->pTableBlockHashObj, nullptr);
    ASSERT_NE(tableEntry, nullptr);
    STSchema* schema = (*tableEntry)->pSchema;
    taosHashCancelIterate(stmt->pTableBlockHashObj, tableEntry);
    SColVal col = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 1, &col));
    EXPECT_EQ(-2, col.value.val);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 2, &col));
    EXPECT_EQ((vector<uint8_t>{0, 1, 0, 255}), (vector<uint8_t>(col.value.pData, col.value.pData + col.value.nData)));
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 3, &col));
    EXPECT_EQ((vector<uint8_t>{65, 0, 66}), (vector<uint8_t>(col.value.pData, col.value.pData + col.value.nData)));
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 4, &col));
    EXPECT_EQ((vector<uint8_t>{65, 0, 0, 0}), (vector<uint8_t>(col.value.pData, col.value.pData + col.value.nData)));
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 5, &col));
    ASSERT_EQ(BSE_SEQUECE_SIZE, col.value.nData);
    uint64_t seq = 0;
    memcpy(&seq, col.value.pData, sizeof(seq));
    SBlobItem item = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tBlobSetGet(table->pBlobSet, seq, &item));
    EXPECT_EQ(4, item.len);
    EXPECT_EQ(0, memcmp(item.data, "\x00\x01\x00\xff", 4));
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
    tDecoderClear(&decoder);
  });
  run("INSERT INTO literal_child USING literal_st TAGS(x'01', x'000100ff', x'410042') "
      "VALUES (x'01', -x'02', 0x000100ff, 0x410042, b'01000001', x'000100ff')");
  run("INSERT INTO literal_child USING literal_st TAGS(x'01', x'000100ff', x'410042') "
      "VALUES (x'01', -x'02', '\\x000100ff', 0x410042, b'01000001', '\\x000100ff')");
  setCheckDdlFunc(nullptr);
  EXPECT_GT(insertChecks, 0);
  run("INSERT INTO literal_child USING literal_st TAGS(b'', b'', x'') "
      "VALUES (0x01, x'', x'', x'', x'', x'')");
  auto expectInsertError = [this](const string& sql, int32_t code) {
    try {
      run(sql);
      FAIL() << "expected insert error";
    } catch (const runtime_error& error) {
      EXPECT_NE(string(error.what()).find("parseInsertSql code:" + to_string(code)), string::npos);
    }
  };
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(x'010000000000000000', x'', x'') "
                    "VALUES (1, 1, x'', x'', x'', x'')", TSDB_CODE_TSC_VALUE_OUT_OF_RANGE);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'0001020304', x'') "
                    "VALUES (1, 1, x'', x'', x'', x'')", TSDB_CODE_PAR_VALUE_TOO_LONG);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'', x'ff') "
                    "VALUES (1, 1, x'', x'', x'', x'')", TSDB_CODE_CHARSET_CONVERT_ERROR);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'', x'') "
                    "VALUES (1, 1, x'', x'ff', x'', x'')", TSDB_CODE_CHARSET_CONVERT_ERROR);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'', '\xff') "
                    "VALUES (1, 1, x'', '', '', x'')", TSDB_CODE_CHARSET_CONVERT_ERROR);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'', '') "
                    "VALUES (1, 1, x'', '', '\xff', x'')", TSDB_CODE_CHARSET_CONVERT_ERROR);
  expectInsertError("INSERT INTO literal_child USING literal_st TAGS(1, x'', '') "
                    "VALUES (1, 1, x'', '', 'ABCD', x'')", TSDB_CODE_PAR_VALUE_TOO_LONG);
  int createChecks = 0;
  setCheckDdlFunc([&](const SQuery* query, ParserStage) {
    ++createChecks;
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SMsgHead), block->size - sizeof(SMsgHead));
    SVCreateTbBatchReq req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVCreateTbBatchReq(&decoder, &req));
    ASSERT_EQ(1, req.nReqs);
    STagVal tag = {};
    tag.cid = 7;
    ASSERT_TRUE(tTagGet((STag*)req.pReqs[0].ctb.pTag, &tag));
    EXPECT_EQ(-1, tag.i64);
    tag = {};
    tag.cid = 8;
    ASSERT_TRUE(tTagGet((STag*)req.pReqs[0].ctb.pTag, &tag));
    EXPECT_EQ((vector<uint8_t>{0, 1, 0, 255}), (vector<uint8_t>(tag.pData, tag.pData + tag.nData)));
    tDeleteSVCreateTbBatchReq(&req);
    tDecoderClear(&decoder);
  });
  run("CREATE TABLE literal_ddl USING literal_st TAGS(- x'01', x'000100ff', x'410042')");
  run("CREATE TABLE literal_ddl_bound USING literal_st (ti, tv, tn) TAGS(- x'01', x'000100ff', x'410042')");
  setCheckDdlFunc(nullptr);
  EXPECT_GT(createChecks, 0);

  int alterChecks = 0;
  setCheckDdlFunc([&](const SQuery* query, ParserStage) {
    ++alterChecks;
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SMsgHead), block->size - sizeof(SMsgHead));
    SVAlterTbReq req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVAlterTbReq(&decoder, &req));
    ASSERT_EQ(TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL, req.action);
    ASSERT_EQ(1, taosArrayGetSize(req.tables));
    auto* table = (SUpdateTableTagVal*)taosArrayGet(req.tables, 0);
    ASSERT_EQ(1, taosArrayGetSize(table->tags));
    auto* tag = (SUpdatedTagVal*)taosArrayGet(table->tags, 0);
    ASSERT_EQ(sizeof(int64_t), tag->nTagVal);
    int64_t actual = 0;
    memcpy(&actual, tag->pTagVal, sizeof(actual));
    EXPECT_EQ(-2, actual);
    destroyAlterTbReq(&req);
    tDecoderClear(&decoder);
  });
  run("ALTER TABLE literal_child SET TAG ti = - x'02'");
  setCheckDdlFunc(nullptr);
  EXPECT_GT(alterChecks, 0);
  run("INSERT INTO literal_child (ts, v) SELECT ts, x'000100ff' FROM literal_child");
  run("INSERT INTO literal_child (ts, i) SELECT ts, x'01af' FROM literal_child");
  run("INSERT INTO literal_child (ts, v) SELECT ts, x'000100ff00' FROM literal_child",
      TSDB_CODE_PAR_VALUE_TOO_LONG);
}

TEST_F(ParserInsertTest, binaryLiteralCsvCompatibility) {
  useDb("root", "test");
  g_mockCatalogService->createTableBuilder("test", "literal_csv", TSDB_NORMAL_TABLE, 5)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("i", TSDB_DATA_TYPE_BIGINT)
      .addColumn("s", TSDB_DATA_TYPE_BINARY, 10)
      .addColumn("v", TSDB_DATA_TYPE_VARBINARY, 10)
      .addColumn("b", TSDB_DATA_TYPE_BLOB, TSDB_MAX_BLOB_LEN)
      .done();
  g_mockCatalogService->createTableBuilder("test", "literal_csv_st", TSDB_SUPER_TABLE, 5, 2)
      .setPrecision(TSDB_TIME_PRECISION_MILLI)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("i", TSDB_DATA_TYPE_BIGINT)
      .addColumn("s", TSDB_DATA_TYPE_BINARY, 10)
      .addColumn("v", TSDB_DATA_TYPE_VARBINARY, 10)
      .addColumn("b", TSDB_DATA_TYPE_BLOB, TSDB_MAX_BLOB_LEN)
      .addTag("ti", TSDB_DATA_TYPE_BIGINT)
      .addTag("tv", TSDB_DATA_TYPE_BINARY, 10)
      .done();
  g_mockCatalogService->createSubTable("test", "literal_csv_st", "literal_csv_child", 2);

  ScopedTestTempDir dir;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dir.code);
#ifdef WINDOWS
  const string path = dir.child("values'case.csv");
#else
  const string path = dir.child("values\\temp\\new\\'case.csv");
#endif
  string sqlPath;
  for (char c : path) {
    if (c == '\\' || c == '\'') sqlPath += '\\';
    sqlPath += c;
  }
  auto writeFile = [&](const string& text) {
    TdFilePtr file = taosOpenFile(path.c_str(), TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_TRUNC);
    ASSERT_NE(file, nullptr);
    EXPECT_EQ((int64_t)text.size(), taosWriteFile(file, text.data(), text.size()));
    ASSERT_EQ(TSDB_CODE_SUCCESS, taosCloseFile(&file));
  };
  int checks = 0;
  bool checkTags = false;
  string expectedTag;
  setCheckDdlFunc([&](const SQuery* query, ParserStage) {
    ++checks;
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SSubmitReq2Msg), block->size - sizeof(SSubmitReq2Msg));
    SSubmitReq2 req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSubmitReq(&decoder, &req, nullptr));
    ASSERT_EQ(1, taosArrayGetSize(req.aSubmitTbData));
    auto* table = (SSubmitTbData*)taosArrayGet(req.aSubmitTbData, 0);
    ASSERT_EQ(1, taosArrayGetSize(table->aRowP));
    auto* entry = (STableDataCxt**)taosHashIterate(stmt->pTableBlockHashObj, nullptr);
    ASSERT_NE(entry, nullptr);
    STSchema* schema = (*entry)->pSchema;
    taosHashCancelIterate(stmt->pTableBlockHashObj, entry);
    SRow* row = (SRow*)taosArrayGetP(table->aRowP, 0);
    SColVal col = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 1, &col));
    EXPECT_EQ(1, col.value.val);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 2, &col));
    EXPECT_EQ("0x01", string((char*)col.value.pData, col.value.nData));
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 3, &col));
    EXPECT_EQ((vector<uint8_t>{1, 0}), (vector<uint8_t>(col.value.pData, col.value.pData + col.value.nData)));
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 4, &col));
    uint64_t seq = 0;
    memcpy(&seq, col.value.pData, sizeof(seq));
    SBlobItem item = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tBlobSetGet(table->pBlobSet, seq, &item));
    ASSERT_EQ(2, item.len);
    EXPECT_EQ(0, memcmp(item.data, "\x01\x00", 2));
    if (checkTags) {
      ASSERT_NE(table->pCreateTbReq, nullptr);
      STagVal tag = {};
      tag.cid = 6;
      ASSERT_TRUE(tTagGet((STag*)table->pCreateTbReq->ctb.pTag, &tag));
      EXPECT_EQ(1, tag.i64);
      tag = {};
      tag.cid = 7;
      ASSERT_TRUE(tTagGet((STag*)table->pCreateTbReq->ctb.pTag, &tag));
      EXPECT_EQ(expectedTag, string((char*)tag.pData, tag.nData));
    }
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
    tDecoderClear(&decoder);
  });
  writeFile("1,0x01,0x01,'\\x0100','\\x0100'\n");
  {
    SCOPED_TRACE("normal CSV");
    run("INSERT INTO literal_csv FILE '" + sqlPath + "'");
  }
  {
    SCOPED_TRACE("SQL tags and CSV");
    run("INSERT INTO literal_csv_child USING literal_csv_st TAGS(x'01', x'4142') FILE '" + sqlPath + "'");
  }
  checkTags = true;
  expectedTag = "0x01";
  writeFile("1,0x01,0x01,'\\x0100','\\x0100',0x01,0x01,'literal_csv_child'\n");
  {
    SCOPED_TRACE("super table CSV");
    run("INSERT INTO literal_csv_st (ts,i,s,v,b,ti,tv,tbname) FILE '" + sqlPath + "'");
  }
  setCheckDdlFunc(nullptr);
  EXPECT_GE(checks, 3);

  auto expectFileError = [&](const string& row, int32_t code) {
    writeFile("1,0x01,0x01,'\\x0100','\\x0100'\n" + row + "\n");
    try {
      run("INSERT INTO literal_csv FILE '" + sqlPath + "'");
      FAIL() << "expected CSV parse error";
    } catch (const runtime_error& error) {
      EXPECT_NE(string(error.what()).find("parseInsertSql code:" + to_string(code)), string::npos);
    }
  };
  expectFileError("2,0x01,0x01,0x01,'\\x0100'", TSDB_CODE_TSC_INVALID_OPERATION);
  expectFileError("2,0x01,0x01,'\\x0100',0x01", TSDB_CODE_TSC_INVALID_OPERATION);
  expectFileError("2,0x01,x'01','\\x0100','\\x0100'", TSDB_CODE_TSC_SQL_SYNTAX_ERROR);
  expectFileError("2,- 0x01,0x01,'\\x0100','\\x0100'", TSDB_CODE_TSC_SQL_SYNTAX_ERROR);

  writeFile("'literal_csv_child',0x01,0x01\n");
  int createChecks = 0;
  setCheckDdlFunc([&](const SQuery* query, ParserStage) {
    ++createChecks;
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SMsgHead), block->size - sizeof(SMsgHead));
    SVCreateTbBatchReq req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSVCreateTbBatchReq(&decoder, &req));
    ASSERT_EQ(1, req.nReqs);
    STagVal tag = {};
    tag.cid = 6;
    ASSERT_TRUE(tTagGet((STag*)req.pReqs[0].ctb.pTag, &tag));
    EXPECT_EQ(1, tag.i64);
    tag = {};
    tag.cid = 7;
    ASSERT_TRUE(tTagGet((STag*)req.pReqs[0].ctb.pTag, &tag));
    EXPECT_EQ("0x01", string((char*)tag.pData, tag.nData));
    tDeleteSVCreateTbBatchReq(&req);
    tDecoderClear(&decoder);
  });
  run("CREATE TABLE USING literal_csv_st (tbname,ti,tv) FILE '" + sqlPath + "'");
  setCheckDdlFunc(nullptr);
  EXPECT_GT(createChecks, 0);

  writeFile("1,0x01,0x01,'\\x0100','\\x0100'\n2,0b10,0b10,'\\x0100','\\x0100'\n");
  struct BatchRowsGuard {
    int32_t saved;
    ~BatchRowsGuard() { tsMaxInsertBatchRows = saved; }
  } guard = {tsMaxInsertBatchRows};
  tsMaxInsertBatchRows = 1;
  const string sql = "INSERT INTO literal_csv FILE '" + sqlPath + "'";
  SCatalog catalog = {};
  SParseContext context = {};
  context.db = "test";
  context.pUser = "root";
  context.isSuperUser = true;
  context.enableSysInfo = true;
  context.privInfo = UINT16_MAX;
  context.macMode = 0;
  context.pCatalog = &catalog;
  context.pTransporter = &catalog;
  context.svrVer = "3.0.0.0";
  context.pSql = sql.c_str();
  context.sqlLen = sql.size();
  char message[1024] = {};
  context.pMsg = message;
  context.msgLen = sizeof(message);
  SQuery* rawQuery = nullptr;
  int32_t code = qParseSql(&context, &rawQuery);
  unique_ptr<SQuery, decltype(&qDestroyQuery)> query(rawQuery, &qDestroyQuery);
  ASSERT_EQ(TSDB_CODE_SUCCESS, code) << message;
  auto checkBatch = [&](int64_t number, const string& text) {
    auto* stmt = (SVnodeModifyOpStmt*)query->pRoot;
    ASSERT_TRUE(stmt->fileProcessing);
    ASSERT_EQ(1, taosArrayGetSize(stmt->pDataBlocks));
    auto* block = (SVgDataBlocks*)taosArrayGetP(stmt->pDataBlocks, 0);
    SDecoder decoder = {};
    tDecoderInit(&decoder, (uint8_t*)block->pData + sizeof(SSubmitReq2Msg), block->size - sizeof(SSubmitReq2Msg));
    SSubmitReq2 req = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tDecodeSubmitReq(&decoder, &req, nullptr));
    ASSERT_EQ(1, taosArrayGetSize(req.aSubmitTbData));
    auto* table = (SSubmitTbData*)taosArrayGet(req.aSubmitTbData, 0);
    ASSERT_EQ(1, taosArrayGetSize(table->aRowP));
    auto* entry = (STableDataCxt**)taosHashIterate(stmt->pTableBlockHashObj, nullptr);
    ASSERT_NE(entry, nullptr);
    STSchema* schema = (*entry)->pSchema;
    taosHashCancelIterate(stmt->pTableBlockHashObj, entry);
    SRow* row = (SRow*)taosArrayGetP(table->aRowP, 0);
    SColVal col = {};
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 1, &col));
    EXPECT_EQ(number, col.value.val);
    ASSERT_EQ(TSDB_CODE_SUCCESS, tRowGet(row, schema, 2, &col));
    EXPECT_EQ(text, string((char*)col.value.pData, col.value.nData));
    tDestroySubmitReq(&req, TSDB_MSG_FLG_DECODE);
    tDecoderClear(&decoder);
  };
  checkBatch(1, "0x01");
  code = qContinueParseSql(&context, nullptr, nullptr, query.get());
  ASSERT_EQ(TSDB_CODE_SUCCESS, code) << message;
  checkBatch(2, "0b10");
}

TEST_F(ParserInsertTest, binaryLiteralBlobBoundary) {
  g_mockCatalogService->createTableBuilder("test", "literal_blob", TSDB_NORMAL_TABLE, 2)
      .setVgid(2)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("b", TSDB_DATA_TYPE_BLOB, TSDB_MAX_BLOB_LEN)
      .done();

  string sql = "insert into literal_blob values (1, x'";
  size_t digits = sql.size();
  sql.append(2 * (TSDB_MAX_BLOB_LEN - BLOBSTR_HEADER_SIZE), '0');
  sql += "')";
  SCatalog catalog = {};
  SParseContext context = {};
  context.db = "test";
  context.pUser = "root";
  context.isSuperUser = true;
  context.enableSysInfo = true;
  context.privInfo = UINT16_MAX;
  context.macMode = 0;
  context.pCatalog = &catalog;
  context.pTransporter = &catalog;
  context.svrVer = "3.0.0.0";
  char message[1024] = {};
  context.pMsg = message;
  context.msgLen = sizeof(message);
  auto parse = [&]() {
    context.pSql = sql.c_str();
    context.sqlLen = sql.size();
    SQuery* query = nullptr;
    int32_t code = qParseSql(&context, &query);
    qDestroyQuery(query);
    return code;
  };
  int32_t code = parse();
  EXPECT_EQ(TSDB_CODE_SUCCESS, code) << tstrerror(code) << ": " << message;
  sql.insert(digits, "00");
  code = parse();
  EXPECT_EQ(TSDB_CODE_BLOB_VALUE_TOO_LONG, code) << tstrerror(code) << ": " << message;
  EXPECT_STREQ("Blob value too long", message);

  SToken token = {};
  size_t tokenStart = sql.find("x'");
  ASSERT_NE(string::npos, tokenStart);
  token.z = &sql[tokenStart];
  token.n = sql.size() - tokenStart - 1;
  SSchema schema = {};
  schema.type = TSDB_DATA_TYPE_BLOB;
  schema.bytes = TSDB_MAX_BLOB_LEN;
  SMsgBuf noMessage = {};
  uint8_t* data = nullptr;
  uint32_t length = 0;
  EXPECT_EQ(TSDB_CODE_BLOB_VALUE_TOO_LONG,
            insParseBinaryLiteralBytes(&token, &schema, &noMessage, nullptr, &data, &length));
  EXPECT_EQ(nullptr, data);
}

}  // namespace ParserTest
