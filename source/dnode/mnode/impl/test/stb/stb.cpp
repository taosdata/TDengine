/**
 * @file stb.cpp
 * @author slguan (slguan@taosdata.com)
 * @brief MNODE module stb tests
 * @version 1.0
 * @date 2022-01-12
 *
 * @copyright Copyright (c) 2022
 *
 */

#include "sut.h"
#include <gtest/gtest-spi.h>
#include "tcompression.h"
#include "tcol.h"
#include "mndDef.h"
#include "mndStb.h"

class MndTestStb : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { test.Init(TD_TMP_DIR_PATH "mnode_test_stb", 9034); }
  static void TearDownTestSuite() { test.Cleanup(); }

  static Testbase test;

 public:
  void SetUp() override {}
  void TearDown() override {}

  void* BuildCreateDbReq(const char* dbname, int32_t* pContLen);
  void* BuildDropDbReq(const char* dbname, int32_t* pContLen);
  void* BuildCreateStbReq(const char* stbname, int32_t* pContLen);
  void* BuildCreateStbDuplicateReq(const char* stbname, int32_t* pContLen);
  void* BuildAlterStbAddTagReq(const char* stbname, const char* tagname, int32_t* pContLen);
  void* BuildAlterStbDropTagReq(const char* stbname, const char* tagname, int32_t* pContLen);
  void* BuildAlterStbUpdateTagNameReq(const char* stbname, const char* tagname, const char* newtagname,
                                      int32_t* pContLen);
  void* BuildAlterStbUpdateTagBytesReq(const char* stbname, const char* tagname, int32_t bytes, int32_t* pContLen);
  void* BuildAlterStbAddColumnReq(const char* stbname, const char* colname, int32_t* pContLen);
  void* BuildAlterStbDropColumnReq(const char* stbname, const char* colname, int32_t* pContLen);
  void* BuildAlterStbUpdateColumnBytesReq(const char* stbname, const char* colname, int32_t bytes, int32_t* pContLen,
                                          int32_t verInBlock);
  void* BuildCreateStbWithCompressReq(const char* stbname, uint32_t compress, int32_t* pContLen);
  void* BuildAlterStbAddColumnWithCompressReq(const char* stbname, const char* colname, uint8_t colType,
                                              int32_t colBytes, uint32_t compress, int32_t* pContLen);
  void* BuildAlterStbModifyColumnCompressReq(const char* stbname, const char* colname, uint32_t compress,
                                             int32_t* pContLen);
};

Testbase MndTestStb::test;

void* MndTestStb::BuildCreateDbReq(const char* dbname, int32_t* pContLen) {
  SCreateDbReq createReq = {0};
  strcpy(createReq.db, dbname);
  createReq.numOfVgroups = 2;
  createReq.buffer = -1;
  createReq.pageSize = -1;
  createReq.pages = -1;
  createReq.daysPerFile = 1000;
  createReq.daysToKeep0 = 3650;
  createReq.daysToKeep1 = 3650;
  createReq.daysToKeep2 = 3650;
  createReq.minRows = 100;
  createReq.maxRows = 4096;
  createReq.walFsyncPeriod = 3000;
  createReq.walLevel = 1;
  createReq.precision = 0;
  createReq.compression = 2;
  createReq.replications = 1;
  createReq.strict = 1;
  createReq.cacheLast = 0;
  createReq.ignoreExist = 1;
  createReq.allowDrop = 1;

  int32_t contLen = tSerializeSCreateDbReq(NULL, 0, &createReq);
  void*   pReq = rpcMallocCont(contLen);
  tSerializeSCreateDbReq(pReq, contLen, &createReq);

  *pContLen = contLen;
  return pReq;
}

void* MndTestStb::BuildDropDbReq(const char* dbname, int32_t* pContLen) {
  SDropDbReq dropdbReq = {0};
  strcpy(dropdbReq.db, dbname);

  int32_t contLen = tSerializeSDropDbReq(NULL, 0, &dropdbReq);
  void*   pReq = rpcMallocCont(contLen);
  tSerializeSDropDbReq(pReq, contLen, &dropdbReq);

  *pContLen = contLen;
  return pReq;
}

void* MndTestStb::BuildCreateStbReq(const char* stbname, int32_t* pContLen) {
  SMCreateStbReq createReq = {0};
  createReq.numOfColumns = 2;
  createReq.numOfTags = 3;
  createReq.igExists = 0;
  createReq.pColumns = taosArrayInit(createReq.numOfColumns, sizeof(SFieldWithOptions));
  createReq.pTags = taosArrayInit(createReq.numOfTags, sizeof(SField));
  strcpy(createReq.name, stbname);

  {
    SFieldWithOptions field = {0};
    field.bytes = 8;
    field.type = TSDB_DATA_TYPE_TIMESTAMP;
    strcpy(field.name, "ts");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SFieldWithOptions field = {0};
    field.bytes = 12;
    field.type = TSDB_DATA_TYPE_BINARY;
    strcpy(field.name, "col1");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SField field = {0};
    field.bytes = 1;
    field.type = TSDB_DATA_TYPE_TINYINT;
    strcpy(field.name, "tag1");
    taosArrayPush(createReq.pTags, &field);
  }

  {
    SField field = {0};
    field.bytes = 8;
    field.type = TSDB_DATA_TYPE_BIGINT;
    strcpy(field.name, "tag2");
    taosArrayPush(createReq.pTags, &field);
  }

  {
    SField field = {0};
    field.bytes = 16;
    field.type = TSDB_DATA_TYPE_BINARY;
    strcpy(field.name, "tag3");
    taosArrayPush(createReq.pTags, &field);
  }

  int32_t tlen = tSerializeSMCreateStbReq(NULL, 0, &createReq);
  void*   pHead = rpcMallocCont(tlen);
  tSerializeSMCreateStbReq(pHead, tlen, &createReq);
  tFreeSMCreateStbReq(&createReq);
  *pContLen = tlen;
  return pHead;
}

void* MndTestStb::BuildCreateStbDuplicateReq(const char* stbname, int32_t* pContLen) {
  SMCreateStbReq createReq = {0};
  createReq.numOfColumns = 2;
  createReq.numOfTags = 4;
  createReq.igExists = 0;
  createReq.pColumns = taosArrayInit(createReq.numOfColumns, sizeof(SFieldWithOptions));
  createReq.pTags = taosArrayInit(createReq.numOfTags, sizeof(SField));
  strcpy(createReq.name, stbname);

  {
    SFieldWithOptions field = {0};
    field.bytes = 8;
    field.type = TSDB_DATA_TYPE_TIMESTAMP;
    strcpy(field.name, "ts");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SFieldWithOptions field = {0};
    field.bytes = 12;
    field.type = TSDB_DATA_TYPE_BINARY;
    strcpy(field.name, "col1");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SField field = {0};
    field.bytes = 1;
    field.type = TSDB_DATA_TYPE_TINYINT;
    strcpy(field.name, "tag1");
    taosArrayPush(createReq.pTags, &field);
  }

  {
    SField field = {0};
    field.bytes = 8;
    field.type = TSDB_DATA_TYPE_BIGINT;
    strcpy(field.name, "tag2");
    taosArrayPush(createReq.pTags, &field);
  }

  {
    SField field = {0};
    field.bytes = 16;
    field.type = TSDB_DATA_TYPE_BINARY;
    strcpy(field.name, "tag3");
    taosArrayPush(createReq.pTags, &field);
  }

  {
    SField field = {0};
    field.bytes = 16;
    field.type = TSDB_DATA_TYPE_BINARY;
    strcpy(field.name, "tag3");
    taosArrayPush(createReq.pTags, &field);
  }

  int32_t tlen = tSerializeSMCreateStbReq(NULL, 0, &createReq);
  void*   pHead = rpcMallocCont(tlen);
  tSerializeSMCreateStbReq(pHead, tlen, &createReq);
  tFreeSMCreateStbReq(&createReq);
  *pContLen = tlen;
  return pHead;
}

void* MndTestStb::BuildAlterStbAddTagReq(const char* stbname, const char* tagname, int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_ADD_TAG;

  SField field = {0};
  field.bytes = 12;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, tagname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbDropTagReq(const char* stbname, const char* tagname, int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_DROP_TAG;

  SField field = {0};
  field.bytes = 12;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, tagname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbUpdateTagNameReq(const char* stbname, const char* tagname, const char* newtagname,
                                                int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 2;
  req.pFields = taosArrayInit(2, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_UPDATE_TAG_NAME;

  SField field = {0};
  field.bytes = 12;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, tagname);
  taosArrayPush(req.pFields, &field);

  SField field2 = {0};
  field2.bytes = 12;
  field2.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field2.name, newtagname);
  taosArrayPush(req.pFields, &field2);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbUpdateTagBytesReq(const char* stbname, const char* tagname, int32_t bytes,
                                                 int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_UPDATE_TAG_BYTES;

  SField field = {0};
  field.bytes = bytes;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, tagname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbAddColumnReq(const char* stbname, const char* colname, int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_ADD_COLUMN;

  SField field = {0};
  field.bytes = 12;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, colname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbDropColumnReq(const char* stbname, const char* colname, int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_DROP_COLUMN;

  SField field = {0};
  field.bytes = 12;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, colname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

void* MndTestStb::BuildAlterStbUpdateColumnBytesReq(const char* stbname, const char* colname, int32_t bytes,
                                                    int32_t* pContLen, int32_t verInBlock) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_UPDATE_COLUMN_BYTES;

  SField field = {0};
  field.bytes = bytes;
  field.type = TSDB_DATA_TYPE_BINARY;
  strcpy(field.name, colname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

TEST_F(MndTestStb, 01_Create_Show_Meta_Drop_Restart_Stb) {
  const char* dbname = "1.d1";
  const char* stbname = "1.d1.stb";

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    ASSERT_EQ(test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname), 0);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  // ----- meta ------
  {
    STableInfoReq infoReq = {0};
    strcpy(infoReq.dbFName, dbname);
    strcpy(infoReq.tbName, "stb");

    int32_t contLen = tSerializeSTableInfoReq(NULL, 0, &infoReq);
    void*   pReq = rpcMallocCont(contLen);
    tSerializeSTableInfoReq(pReq, contLen, &infoReq);

    SRpcMsg* pMsg = test.SendReq(TDMT_MND_TABLE_META, pReq, contLen);
    ASSERT_NE(pMsg, nullptr);
    ASSERT_EQ(pMsg->code, 0);

    STableMetaRsp metaRsp = {0};
    tDeserializeSTableMetaRsp(pMsg->pCont, pMsg->contLen, &metaRsp);
    rpcFreeCont(pMsg->pCont);

    EXPECT_STREQ(metaRsp.dbFName, dbname);
    EXPECT_STREQ(metaRsp.tbName, "stb");
    EXPECT_STREQ(metaRsp.stbName, "stb");
    EXPECT_EQ(metaRsp.numOfColumns, 2);
    EXPECT_EQ(metaRsp.numOfTags, 3);
    EXPECT_EQ(metaRsp.precision, TSDB_TIME_PRECISION_MILLI);
    EXPECT_EQ(metaRsp.tableType, TSDB_SUPER_TABLE);
    EXPECT_EQ(metaRsp.sversion, 1);
    EXPECT_EQ(metaRsp.tversion, 1);
    EXPECT_GT(metaRsp.suid, 0);
    EXPECT_GT(metaRsp.tuid, 0);
    EXPECT_EQ(metaRsp.vgId, 0);

    {
      SSchema* pSchema = &metaRsp.pSchemas[0];
      EXPECT_EQ(pSchema->type, TSDB_DATA_TYPE_TIMESTAMP);
      EXPECT_EQ(pSchema->colId, 1);
      EXPECT_EQ(pSchema->bytes, 8);
      EXPECT_STREQ(pSchema->name, "ts");
    }

    {
      SSchema* pSchema = &metaRsp.pSchemas[1];
      EXPECT_EQ(pSchema->type, TSDB_DATA_TYPE_BINARY);
      EXPECT_EQ(pSchema->colId, 2);
      EXPECT_EQ(pSchema->bytes, 12);
      EXPECT_STREQ(pSchema->name, "col1");
    }

    {
      SSchema* pSchema = &metaRsp.pSchemas[2];
      EXPECT_EQ(pSchema->type, TSDB_DATA_TYPE_TINYINT);
      EXPECT_EQ(pSchema->colId, 3);
      EXPECT_EQ(pSchema->bytes, 1);
      EXPECT_STREQ(pSchema->name, "tag1");
    }

    {
      SSchema* pSchema = &metaRsp.pSchemas[3];
      EXPECT_EQ(pSchema->type, TSDB_DATA_TYPE_BIGINT);
      EXPECT_EQ(pSchema->colId, 4);
      EXPECT_EQ(pSchema->bytes, 8);
      EXPECT_STREQ(pSchema->name, "tag2");
    }

    {
      SSchema* pSchema = &metaRsp.pSchemas[4];
      EXPECT_EQ(pSchema->type, TSDB_DATA_TYPE_BINARY);
      EXPECT_EQ(pSchema->colId, 5);
      EXPECT_EQ(pSchema->bytes, 16);
      EXPECT_STREQ(pSchema->name, "tag3");
    }

    tFreeSTableMetaRsp(&metaRsp);
  }

  // Restart() reconnects the client; the embedded mnode remains running.
  test.Restart();

  {
    ASSERT_EQ(test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname), 0);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    SMDropStbReq dropReq = {0};
    strcpy(dropReq.name, stbname);

    int32_t contLen = tSerializeSMDropStbReq(NULL, 0, &dropReq);
    void*   pHead = rpcMallocCont(contLen);
    tSerializeSMDropStbReq(pHead, contLen, &dropReq);

    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_STB, pHead, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    ASSERT_EQ(test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname), 0);
    EXPECT_EQ(test.GetShowRows(), 0);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

// A missing system table produces an RPC error without a body. Exercise that
// response after a client restart, including clearing a previous valid result
// and issuing another valid request after the error.
TEST_F(MndTestStb, Show_Error_After_Client_Restart) {
  ASSERT_EQ(test.SendShowReq(TSDB_MGMT_TABLE_CLUSTER, "ins_cluster", ""), 0);
  ASSERT_EQ(test.GetShowRows(), 1);
  test.Restart();

  SRetrieveTableReq req = {0};
  strcpy(req.tb, "ins_missing_stb_test");
  int32_t contLen = tSerializeSRetrieveTableReq(NULL, 0, &req);
  void*   pReq = rpcMallocCont(contLen);
  ASSERT_NE(pReq, nullptr);
  tSerializeSRetrieveTableReq(pReq, contLen, &req);
  SRpcMsg* pRsp = test.SendReq(TDMT_MND_SYSTABLE_RETRIEVE, pReq, contLen);
  int32_t rspCode = pRsp->code;
  int32_t rspLen = pRsp->contLen;
  // A zero-byte wire response may still own an RPC receive buffer.
  rpcFreeCont(pRsp->pCont);
  pRsp->pCont = nullptr;
  ASSERT_EQ(rspCode, TSDB_CODE_PAR_TABLE_NOT_EXIST);
  EXPECT_EQ(rspLen, 0);

  int32_t code = 0;
  EXPECT_NONFATAL_FAILURE(code = test.SendShowReq(TSDB_MGMT_TABLE_STB, req.tb, ""), "table:ins_missing_stb_test");
  EXPECT_EQ(code, TSDB_CODE_PAR_TABLE_NOT_EXIST);
  EXPECT_EQ(test.GetShowRows(), 0);
  ASSERT_EQ(test.SendShowReq(TSDB_MGMT_TABLE_CLUSTER, "ins_cluster", ""), 0);
  EXPECT_EQ(test.GetShowRows(), 1);
}

TEST(ShowResponseTest, EmptyBodiesClearRowsAndReportErrors) {
  class ShowResponseTestbase : public Testbase {
   public:
    using Testbase::ProcessShowRsp;
  };
  ShowResponseTestbase test;
  SRpcMsg rsp = {0};
  rsp.contLen = sizeof(SRetrieveMetaTableRsp);
  rsp.pCont = rpcMallocCont(rsp.contLen);
  ASSERT_NE(rsp.pCont, nullptr);
  memset(rsp.pCont, 0, rsp.contLen);
  static_cast<SRetrieveMetaTableRsp*>(rsp.pCont)->numOfRows = htonl(1);
  ASSERT_EQ(test.ProcessShowRsp(&rsp, "ins_cluster", ""), 0);
  EXPECT_EQ(test.GetShowRows(), 1);
  EXPECT_EQ(rsp.pCont, nullptr);

  rsp = {};
  rsp.code = TSDB_CODE_PAR_TABLE_NOT_EXIST;
  int32_t code = 0;
  EXPECT_NONFATAL_FAILURE(
      code = test.ProcessShowRsp(&rsp, "ins_missing_stb_test", ""),
      "table:ins_missing_stb_test");
  EXPECT_EQ(code, TSDB_CODE_PAR_TABLE_NOT_EXIST);
  EXPECT_EQ(test.GetShowRows(), 0);
  EXPECT_EQ(rsp.pCont, nullptr);

  rsp.pCont = rpcMallocCont(0);
  ASSERT_NE(rsp.pCont, nullptr);
  EXPECT_NONFATAL_FAILURE(
      code = test.ProcessShowRsp(&rsp, "ins_missing_stb_test", ""),
      "table:ins_missing_stb_test");
  EXPECT_EQ(code, TSDB_CODE_PAR_TABLE_NOT_EXIST);
  EXPECT_EQ(test.GetShowRows(), 0);
  EXPECT_EQ(rsp.pCont, nullptr);

  rsp.code = 0;
  EXPECT_NONFATAL_FAILURE(
      code = test.ProcessShowRsp(&rsp, "ins_cluster", ""),
      "invalid response body");
  EXPECT_EQ(code, TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(test.GetShowRows(), 0);
}

TEST_F(MndTestStb, 02_Alter_Stb_AddTag) {
  const char* dbname = "1.d2";
  const char* stbname = "1.d2.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddTagReq("1.d3.stb", "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_DB_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddTagReq("1.d2.stb3", "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_STB_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddTagReq(stbname, "tag3", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddTagReq(stbname, "col1", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddTagReq(stbname, "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 03_Alter_Stb_DropTag) {
  const char* dbname = "1.d3";
  const char* stbname = "1.d3.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropTagReq(stbname, "tag5", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropTagReq(stbname, "tag3", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 04_Alter_Stb_AlterTagName) {
  const char* dbname = "1.d4";
  const char* stbname = "1.d4.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "tag5", "tag6", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "col1", "tag6", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "tag3", "col1", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "tag3", "tag2", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }
  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "tag3", "tag2", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagNameReq(stbname, "tag3", "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 05_Alter_Stb_AlterTagBytes) {
  const char* dbname = "1.d5";
  const char* stbname = "1.d5.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagBytesReq(stbname, "tag5", 12, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagBytesReq(stbname, "tag1", 13, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_STB_OPTION);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagBytesReq(stbname, "tag3", 8, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_ROW_BYTES);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateTagBytesReq(stbname, "tag3", 20, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 06_Alter_Stb_AddColumn) {
  const char* dbname = "1.d6";
  const char* stbname = "1.d6.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq("1.d7.stb", "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_DB_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq("1.d6.stb3", "tag4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_STB_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq(stbname, "tag3", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_TAG_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq(stbname, "col1", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_ALREADY_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq(stbname, "col2", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 07_Alter_Stb_DropColumn) {
  const char* dbname = "1.d7";
  const char* stbname = "1.d7.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropColumnReq(stbname, "col4", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropColumnReq(stbname, "col1", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_PAR_INVALID_DROP_COL);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropColumnReq(stbname, "ts", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_STB_ALTER_OPTION);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbAddColumnReq(stbname, "col2", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbDropColumnReq(stbname, "col1", &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 08_Alter_Stb_AlterTagBytes) {
  const char* dbname = "1.d8";
  const char* stbname = "1.d8.stb";
  int32_t     contLen = 0;

  {
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "col5", 12, &contLen, 0);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "ts", 8, &contLen, 0);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_STB_OPTION);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "col1", 8, &contLen, 0);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_ROW_BYTES);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "col1", TSDB_MAX_BYTES_PER_ROW, &contLen, 0);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_INVALID_ROW_BYTES);
    rpcFreeCont(pRsp->pCont);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "col1", 20, &contLen, 0);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildAlterStbUpdateColumnBytesReq(stbname, "col_not_exist", 20, &contLen, 1);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);

    test.SendShowReq(TSDB_MGMT_TABLE_STB, "ins_stables", dbname);
    EXPECT_EQ(test.GetShowRows(), 1);
  }

  {
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 09_Create_Duplicate_Stb) {
  const char* dbname = "1.d2";
  const char* stbname = "1.d2.stb";

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbDuplicateReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_DUP_COL_NAMES);
    rpcFreeCont(pRsp->pCont);
  }
}

void* MndTestStb::BuildCreateStbWithCompressReq(const char* stbname, uint32_t compress, int32_t* pContLen) {
  SMCreateStbReq createReq = {0};
  createReq.numOfColumns = 2;
  createReq.numOfTags = 1;
  createReq.igExists = 0;
  createReq.pColumns = taosArrayInit(createReq.numOfColumns, sizeof(SFieldWithOptions));
  createReq.pTags = taosArrayInit(createReq.numOfTags, sizeof(SField));
  strcpy(createReq.name, stbname);

  {
    SFieldWithOptions field = {0};
    field.bytes = 8;
    field.type = TSDB_DATA_TYPE_TIMESTAMP;
    strcpy(field.name, "ts");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SFieldWithOptions field = {0};
    field.bytes = 4;
    field.type = TSDB_DATA_TYPE_INT;
    field.compress = compress;
    strcpy(field.name, "col1");
    taosArrayPush(createReq.pColumns, &field);
  }

  {
    SField field = {0};
    field.bytes = 1;
    field.type = TSDB_DATA_TYPE_TINYINT;
    strcpy(field.name, "tag1");
    taosArrayPush(createReq.pTags, &field);
  }

  int32_t tlen = tSerializeSMCreateStbReq(NULL, 0, &createReq);
  void*   pHead = rpcMallocCont(tlen);
  tSerializeSMCreateStbReq(pHead, tlen, &createReq);
  tFreeSMCreateStbReq(&createReq);
  *pContLen = tlen;
  return pHead;
}

void* MndTestStb::BuildAlterStbAddColumnWithCompressReq(const char* stbname, const char* colname, uint8_t colType,
                                                        int32_t colBytes, uint32_t compress, int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SFieldWithOptions));
  req.alterType = TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION;

  SFieldWithOptions field = {0};
  field.bytes = colBytes;
  field.type = colType;
  field.compress = compress;
  strcpy(field.name, colname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

// Construct a compress uint32_t from encode, compress algorithm, and level
static uint32_t makeCompress(uint8_t encode, uint8_t compressAlg, uint8_t level) {
  uint32_t ret = 0;
  SET_COMPRESS(encode, compressAlg, level, ret);
  return ret;
}

TEST_F(MndTestStb, 10_Create_Stb_InvalidCompress) {
  const char* dbname = "1.d10";
  const char* stbname = "1.d10.stb";

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  // invalid encode: RLE(3) is only valid for BOOL, not for INT
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_RLE, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_ENCODE_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // invalid compress: TSZ(4) is only valid for FLOAT/DOUBLE, not for INT
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_TSZ, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_COMPRESS_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // invalid level: 99 is not a valid level
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_LZ4, 99);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_COMPRESS_LEVEL_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // invalid encode value (6 is not a defined encode)
  {
    uint32_t badCompress = makeCompress(6, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_ENCODE_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // valid compress: SIMPLE8B + LZ4 + MEDIUM is valid for INT
  {
    uint32_t goodCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, goodCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

TEST_F(MndTestStb, 11_Alter_Stb_AddColumn_InvalidCompress) {
  const char* dbname = "1.d11";
  const char* stbname = "1.d11.stb";

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbReq(stbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  // add column with invalid encode: RLE is only valid for BOOL, not INT
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_RLE, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbAddColumnWithCompressReq(stbname, "col2", TSDB_DATA_TYPE_INT, 4, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_ENCODE_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // add column with invalid compress: TSZ only valid for FLOAT/DOUBLE
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_TSZ, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbAddColumnWithCompressReq(stbname, "col2", TSDB_DATA_TYPE_INT, 4, badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_COMPRESS_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // add column with valid compress should succeed
  {
    uint32_t goodCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_ZSTD, TSDB_COLVAL_LEVEL_HIGH);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbAddColumnWithCompressReq(stbname, "col2", TSDB_DATA_TYPE_INT, 4, goodCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

void* MndTestStb::BuildAlterStbModifyColumnCompressReq(const char* stbname, const char* colname, uint32_t compress,
                                                       int32_t* pContLen) {
  SMAlterStbReq req = {0};
  strcpy(req.name, stbname);
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  req.alterType = TSDB_ALTER_TABLE_UPDATE_COLUMN_COMPRESS;

  SField field = {0};
  field.bytes = (int32_t)compress;
  field.type = 0;
  strcpy(field.name, colname);
  taosArrayPush(req.pFields, &field);

  int32_t contLen = tSerializeSMAlterStbReq(NULL, 0, &req);
  void*   pHead = rpcMallocCont(contLen);
  tSerializeSMAlterStbReq(pHead, contLen, &req);

  *pContLen = contLen;
  taosArrayDestroy(req.pFields);
  return pHead;
}

TEST_F(MndTestStb, 12_Alter_Stb_ModifyColumnCompress) {
  const char* dbname = "1.d12";
  const char* stbname = "1.d12.stb";

  {
    int32_t  contLen = 0;
    void*    pReq = BuildCreateDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  // create stb with valid compress
  {
    uint32_t goodCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildCreateStbWithCompressReq(stbname, goodCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_CREATE_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  // modify column compress with invalid encode: RLE is only valid for BOOL, not INT
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_RLE, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbModifyColumnCompressReq(stbname, "col1", badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_ENCODE_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // modify column compress with invalid compress alg: TSZ only for FLOAT/DOUBLE
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_TSZ, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbModifyColumnCompressReq(stbname, "col1", badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_COMPRESS_PARAM_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // modify column compress with invalid level
  {
    uint32_t badCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_LZ4, 99);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbModifyColumnCompressReq(stbname, "col1", badCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_TSC_COMPRESS_LEVEL_ERROR);
    rpcFreeCont(pRsp->pCont);
  }

  // modify column compress with valid values should succeed
  {
    uint32_t goodCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_ZSTD, TSDB_COLVAL_LEVEL_HIGH);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbModifyColumnCompressReq(stbname, "col1", goodCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }

  // modify non-existent column should fail
  {
    uint32_t goodCompress = makeCompress(TSDB_COLVAL_ENCODE_SIMPLE8B, TSDB_COLVAL_COMPRESS_LZ4, TSDB_COLVAL_LEVEL_MEDIUM);
    int32_t  contLen = 0;
    void*    pReq = BuildAlterStbModifyColumnCompressReq(stbname, "col_not_exist", goodCompress, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_ALTER_STB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, TSDB_CODE_MND_COLUMN_NOT_EXIST);
    rpcFreeCont(pRsp->pCont);
  }

  {
    int32_t  contLen = 0;
    void*    pReq = BuildDropDbReq(dbname, &contLen);
    SRpcMsg* pRsp = test.SendReq(TDMT_MND_DROP_DB, pReq, contLen);
    ASSERT_NE(pRsp, nullptr);
    ASSERT_EQ(pRsp->code, 0);
    rpcFreeCont(pRsp->pCont);
  }
}

// ---- col id budget of ADD COLUMN / ADD TAG (no server needed) ----
// Column and tag ids of a super table come from one ever-growing counter (nextColId) and are never reused. The hidden
// receive-time column owns the fixed id TSDB_RECV_TIME_COL_ID (INT16_MAX - 1), so ADD COLUMN / ADD TAG must stop handing
// out ids before that value, with or without the hidden column. The counter is set directly on the object, so no
// ADD/DROP loop is needed to burn ids.
namespace {

void setName(char* dst, const char* src) { tstrncpy(dst, src, TSDB_COL_NAME_LEN); }

// ts + c1 (+ the hidden column), one tag, nextColId as given
struct StbFixture {
  SStbObj stb = {};

  StbFixture(int32_t nextColId, bool withRecvCol) {
    tstrncpy(stb.name, "1.db.stb", sizeof(stb.name));
    stb.nextColId = nextColId;
    stb.numOfColumns = withRecvCol ? 3 : 2;
    stb.numOfTags = 1;
    stb.pColumns = (SSchema*)taosMemoryCalloc(stb.numOfColumns, sizeof(SSchema));
    stb.pCmpr = (SColCmpr*)taosMemoryCalloc(stb.numOfColumns, sizeof(SColCmpr));
    stb.pTags = (SSchema*)taosMemoryCalloc(1, sizeof(SSchema));
    stb.pColumns[0] = {TSDB_DATA_TYPE_TIMESTAMP, 0, 1, 8, ""};
    setName(stb.pColumns[0].name, "ts");
    stb.pColumns[1] = {TSDB_DATA_TYPE_INT, 0, 2, 4, ""};
    setName(stb.pColumns[1].name, "c1");
    if (withRecvCol) {
      stb.pColumns[2] = {TSDB_DATA_TYPE_TIMESTAMP, 0, TSDB_RECV_TIME_COL_ID, 8, ""};
      setName(stb.pColumns[2].name, "__taos_recv_time_col");
    }
    for (int32_t i = 0; i < stb.numOfColumns; ++i) stb.pCmpr[i].id = stb.pColumns[i].colId;
    stb.pTags[0] = {TSDB_DATA_TYPE_INT, 0, 3, 4, ""};
    setName(stb.pTags[0].name, "t1");
  }

  ~StbFixture() {
    taosMemoryFree(stb.pColumns);
    taosMemoryFree(stb.pCmpr);
    taosMemoryFree(stb.pTags);
  }
};

// frees what mndAllocStbSchemas gave the working copy
void freeNew(SStbObj* pNew) {
  taosMemoryFreeClear(pNew->pColumns);
  taosMemoryFreeClear(pNew->pCmpr);
  taosMemoryFreeClear(pNew->pTags);
  taosMemoryFreeClear(pNew->pExtSchemas);
}

int32_t addColumn(const StbFixture& f, const char* name, SStbObj* pNew) {
  SMAlterStbReq req = {};
  req.numOfFields = 1;
  req.pFields = taosArrayInit(1, sizeof(SField));
  SField field = {};
  field.type = TSDB_DATA_TYPE_INT;
  field.bytes = 4;
  setName(field.name, name);
  taosArrayPush(req.pFields, &field);
  *pNew = f.stb;
  int32_t code = mndAddSuperTableColumn(&f.stb, pNew, &req, 1, 0);
  taosArrayDestroy(req.pFields);
  return code;
}

int32_t addTag(const StbFixture& f, const char* name, SStbObj* pNew) {
  SArray* pFields = taosArrayInit(1, sizeof(SField));
  SField  field = {};
  field.type = TSDB_DATA_TYPE_INT;
  field.bytes = 4;
  setName(field.name, name);
  taosArrayPush(pFields, &field);
  *pNew = f.stb;
  int32_t code = mndAddSuperTableTag(&f.stb, pNew, pFields, 1);
  taosArrayDestroy(pFields);
  return code;
}

}  // namespace

class MndStbColId : public ::testing::TestWithParam<bool> {};

// the last id below the hidden column id is still handed out, and the id is not the hidden one
TEST_P(MndStbColId, LastIdBelowRecvTimeColIdIsAccepted) {
  StbFixture f(TSDB_RECV_TIME_COL_ID - 2, GetParam());
  SStbObj    n = {};
  ASSERT_EQ(0, addColumn(f, "c_last", &n));
  EXPECT_EQ(TSDB_RECV_TIME_COL_ID - 2, n.pColumns[f.stb.numOfColumns - (GetParam() ? 1 : 0)].colId);
  EXPECT_EQ(TSDB_RECV_TIME_COL_ID - 1, n.nextColId);
  if (GetParam()) EXPECT_EQ(TSDB_RECV_TIME_COL_ID, n.pColumns[n.numOfColumns - 1].colId);  // hidden column still last
  freeNew(&n);

  SStbObj t = {};
  ASSERT_EQ(0, addTag(f, "t_last", &t));
  EXPECT_EQ(TSDB_RECV_TIME_COL_ID - 2, t.pTags[1].colId);
  freeNew(&t);
}

// once the counter reaches the hidden column id, neither a column nor a tag may be added
TEST_P(MndStbColId, IdReachingRecvTimeColIdIsRejected) {
  // a plain array instead of a braced-init-list: MSVC cannot deduce auto&&/initializer_list
  // element type here, and INT16_MAX may resolve to a narrower type on Windows.
  const int32_t nextIds[] = {(int32_t)(TSDB_RECV_TIME_COL_ID - 1), (int32_t)TSDB_RECV_TIME_COL_ID,
                             (int32_t)(TSDB_RECV_TIME_COL_ID + 1), (int32_t)INT16_MAX};
  for (int32_t next : nextIds) {
    StbFixture f(next, GetParam());
    SStbObj    n = {};
    EXPECT_NE(0, addColumn(f, "c_over", &n)) << "nextColId " << next;
    freeNew(&n);
    SStbObj t = {};
    EXPECT_NE(0, addTag(f, "t_over", &t)) << "nextColId " << next;
    freeNew(&t);
  }
}

INSTANTIATE_TEST_SUITE_P(WithAndWithoutRecvCol, MndStbColId, ::testing::Bool());
