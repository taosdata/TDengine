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

#include "tsdb.h"
#include "tsdbFS2.h"
#include "tjson.h"
#include "cJSON.h"

#define TSDB_SNAP_MSG_VER 1

// fset partition
static int32_t tsdbFSetPartCmprFn(STsdbFSetPartition* x, STsdbFSetPartition* y) {
  if (x->fid < y->fid) return -1;
  if (x->fid > y->fid) return 1;
  return 0;
}

static int32_t tVersionRangeCmprFn(SVersionRange* x, SVersionRange* y) {
  if (x->minVer < y->minVer) return -1;
  if (x->minVer > y->minVer) return 1;
  if (x->maxVer < y->maxVer) return -1;
  if (x->maxVer > y->maxVer) return 1;
  return 0;
}

static int32_t tsdbTFileSetRangeCmprFn(STFileSetRange* x, STFileSetRange* y) {
  if (x->fid < y->fid) return -1;
  if (x->fid > y->fid) return 1;
  return 0;
}

STsdbFSetPartition* tsdbFSetPartitionCreate() {
  STsdbFSetPartition* pSP = taosMemoryCalloc(1, sizeof(STsdbFSetPartition));
  if (pSP == NULL) {
    return NULL;
  }
  for (int32_t i = 0; i < TSDB_FSET_RANGE_TYP_MAX; i++) {
    TARRAY2_INIT(&pSP->verRanges[i]);
  }
  return pSP;
}

void tsdbFSetPartitionClear(STsdbFSetPartition** ppSP) {
  if (ppSP == NULL || ppSP[0] == NULL) {
    return;
  }
  for (int32_t i = 0; i < TSDB_FSET_RANGE_TYP_MAX; i++) {
    TARRAY2_DESTROY(&ppSP[0]->verRanges[i], NULL);
  }
  taosMemoryFree(ppSP[0]);
  ppSP[0] = NULL;
}

static int32_t tsdbFTypeToFRangeType(tsdb_ftype_t ftype) {
  switch (ftype) {
    case TSDB_FTYPE_HEAD:
      return TSDB_FSET_RANGE_TYP_HEAD;
    case TSDB_FTYPE_DATA:
      return TSDB_FSET_RANGE_TYP_DATA;
    case TSDB_FTYPE_SMA:
      return TSDB_FSET_RANGE_TYP_SMA;
    case TSDB_FTYPE_TOMB:
      return TSDB_FSET_RANGE_TYP_TOMB;
    case TSDB_FTYPE_STT:
      return TSDB_FSET_RANGE_TYP_STT;
  }
  return TSDB_FSET_RANGE_TYP_MAX;
}

static int32_t tsdbTFileSetToFSetPartition(STFileSet* fset, STsdbFSetPartition** ppSP) {
  STsdbFSetPartition* p = tsdbFSetPartitionCreate();
  if (p == NULL) {
    return terrno;
  }

  p->fid = fset->fid;

  int32_t code = 0;
  int32_t typ = 0;
  int32_t corrupt = false;
  int32_t count = 0;
  for (int32_t ftype = TSDB_FTYPE_MIN; ftype < TSDB_FTYPE_MAX; ++ftype) {
    if (fset->farr[ftype] == NULL) continue;
    typ = tsdbFTypeToFRangeType(ftype);
    STFile* f = fset->farr[ftype]->f;
    if (f->maxVer > fset->maxVerValid) {
      corrupt = true;
      tsdbError("skip incomplete data file: fid:%d, maxVerValid:%" PRId64 ", minVer:%" PRId64 ", maxVer:%" PRId64
                ", ftype: %d",
                fset->fid, fset->maxVerValid, f->minVer, f->maxVer, ftype);
      continue;
    }
    count++;
    SVersionRange vr = {.minVer = f->minVer, .maxVer = f->maxVer};
    code = TARRAY2_SORT_INSERT(&p->verRanges[typ], vr, tVersionRangeCmprFn);
    if (code) {
      tsdbFSetPartitionClear(&p);
      return code;
    }
  }

  typ = TSDB_FSET_RANGE_TYP_STT;
  const SSttLvl* lvl;
  TARRAY2_FOREACH(fset->lvlArr, lvl) {
    STFileObj* fobj;
    TARRAY2_FOREACH(lvl->fobjArr, fobj) {
      STFile* f = fobj->f;
      if (f->maxVer > fset->maxVerValid) {
        corrupt = true;
        tsdbError("skip incomplete stt file.fid:%d, maxVerValid:%" PRId64 ", minVer:%" PRId64 ", maxVer:%" PRId64
                  ", ftype: %d",
                  fset->fid, fset->maxVerValid, f->minVer, f->maxVer, typ);
        continue;
      }
      count++;
      SVersionRange vr = {.minVer = f->minVer, .maxVer = f->maxVer};
      code = TARRAY2_SORT_INSERT(&p->verRanges[typ], vr, tVersionRangeCmprFn);
      if (code) {
        tsdbFSetPartitionClear(&p);
        return code;
      }
    }
  }
  if (corrupt && count == 0) {
    SVersionRange vr = {.minVer = VERSION_MIN, .maxVer = fset->maxVerValid};
    code = TARRAY2_SORT_INSERT(&p->verRanges[typ], vr, tVersionRangeCmprFn);
    if (code) {
      tsdbFSetPartitionClear(&p);
      return code;
    }
  }
  ppSP[0] = p;
  return 0;
}

static int32_t tsdbFSetPartitionToJson(STsdbFSetPartition* part, SJson* sets) {
  static const char* names[] = {"head", "data", "sma", "tomb", "stt"};
  int32_t code = 0;
  SJson* set = tjsonCreateObject();
  if (set == NULL) return terrno;

  if ((code = tjsonAddIntegerToObject(set, "fid", part->fid)) != 0) goto _exit;
  SJson* ranges = tjsonAddArrayToObject(set, "ranges");
  if (ranges == NULL) {
    code = terrno;
    goto _exit;
  }
  for (int32_t i = 0; i < TSDB_FSET_RANGE_TYP_MAX; ++i) {
    SVersionRange range;
    TARRAY2_FOREACH(&part->verRanges[i], range) {
      SJson* item = tjsonCreateObject();
      if (item == NULL) {
        code = terrno;
        goto _exit;
      }
      if ((code = tjsonAddStringToObject(item, "type", names[i])) != 0 ||
          (code = tjsonAddIntegerToObject(item, "minVer", range.minVer)) != 0 ||
          (code = tjsonAddIntegerToObject(item, "maxVer", range.maxVer)) != 0 ||
          (code = tjsonAddItemToArray(ranges, item)) != 0) {
        tjsonDelete(item);
        goto _exit;
      }
    }
  }
  code = tjsonAddItemToArray(sets, set);
  if (code == 0) set = NULL;

_exit:
  tjsonDelete(set);
  return code;
}

int32_t tsdbFSetSnapshotToJson(const TFileSetArray* fsets, char** json) {
  int32_t code = 0;
  SJson* root = tjsonCreateObject();
  if (root == NULL) return terrno;
  *json = NULL;
  if ((code = tjsonAddIntegerToObject(root, "version", 1)) != 0) goto _exit;
  SJson* sets = tjsonAddArrayToObject(root, "sets");
  if (sets == NULL) {
    code = terrno;
    goto _exit;
  }
  STFileSet* fset;
  TARRAY2_FOREACH(fsets, fset) {
    STsdbFSetPartition* part = NULL;
    code = tsdbTFileSetToFSetPartition(fset, &part);
    if (code != 0) goto _exit;
    code = tsdbFSetPartitionToJson(part, sets);
    tsdbFSetPartitionClear(&part);
    if (code != 0) goto _exit;
  }
  *json = tjsonToString(root);
  if (*json == NULL) code = terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;

_exit:
  tjsonDelete(root);
  return code;
}

static int32_t tsdbFSetJsonInt64(const cJSON* item, int64_t* value) {
  if (cJSON_IsString(item) && item->valuestring && item->valuestring[0]) {
    const char* text = item->valuestring;
    const char* digits = text;
    const char* maxDigits = "9223372036854775807";
    if (*digits == '-') {
      ++digits;
      maxDigits = "9223372036854775808";
    }
    const char* p = digits;
    if (*p == '\0') return TSDB_CODE_INVALID_DATA_FMT;
    for (; *p; ++p) {
      if (*p < '0' || *p > '9') return TSDB_CODE_INVALID_DATA_FMT;
    }
    while (*digits == '0') ++digits;
    size_t len = strlen(digits);
    if (len > 19 || (len == 19 && strcmp(digits, maxDigits) > 0)) return TSDB_CODE_INVALID_DATA_FMT;
    char* end = NULL;
    int64_t parsed = taosStr2Int64(text, &end, 10);
    if (end == NULL || *end != '\0') return TSDB_CODE_INVALID_DATA_FMT;
    *value = parsed;
    return 0;
  }
  const double limit = 9007199254740991.0;
  if (!cJSON_IsNumber(item) || !(item->valuedouble >= -limit && item->valuedouble <= limit)) {
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  int64_t parsed = (int64_t)item->valuedouble;
  if ((double)parsed != item->valuedouble) return TSDB_CODE_INVALID_DATA_FMT;
  *value = parsed;
  return 0;
}

static int32_t tsdbFSetJsonReadRanges(const cJSON* ranges, STsdbFSetPartition* part) {
  static const char* names[] = {"head", "data", "sma", "tomb", "stt"};
  if (!cJSON_IsArray(ranges)) return TSDB_CODE_INVALID_DATA_FMT;
  const cJSON* item;
  cJSON_ArrayForEach(item, ranges) {
    const cJSON* type = cJSON_GetObjectItemCaseSensitive(item, "type");
    SVersionRange range = {0};
    // A file holding no versioned data is snapshotted as {minVer: VERSION_MAX, maxVer: VERSION_MIN}, so an
    // inverted range is expected and skipped when computing sver; only maxVer == VERSION_MAX must be
    // rejected here, otherwise that sver would overflow.
    if (!cJSON_IsObject(item) || !cJSON_IsString(type) || type->valuestring == NULL ||
        tsdbFSetJsonInt64(cJSON_GetObjectItemCaseSensitive(item, "minVer"), &range.minVer) != 0 ||
        tsdbFSetJsonInt64(cJSON_GetObjectItemCaseSensitive(item, "maxVer"), &range.maxVer) != 0 ||
        range.maxVer == VERSION_MAX) {
      return TSDB_CODE_INVALID_DATA_FMT;
    }
    int32_t typ = 0;
    while (typ < TSDB_FSET_RANGE_TYP_MAX && strcmp(type->valuestring, names[typ]) != 0) ++typ;
    if (typ == TSDB_FSET_RANGE_TYP_MAX) return TSDB_CODE_INVALID_DATA_FMT;
    int32_t code = TARRAY2_APPEND(&part->verRanges[typ], range);
    if (code != 0) return code;
  }
  return 0;
}

int32_t tsdbFSetJsonToRangeDiff(const char* json, TFileSetRangeArray** ppRanges) {
  int32_t code = 0;
  SJson* root = cJSON_ParseWithOpts(json, NULL, 1);
  STsdbFSetPartList* parts = NULL;
  STsdbFSetPartition* part = NULL;
  SHashObj* ids = NULL;
  *ppRanges = NULL;
  const cJSON* version = cJSON_GetObjectItemCaseSensitive(root, "version");
  const cJSON* sets = cJSON_GetObjectItemCaseSensitive(root, "sets");
  int64_t format = 0;
  if (!cJSON_IsObject(root) || tsdbFSetJsonInt64(version, &format) != 0 || format != 1 || !cJSON_IsArray(sets)) {
    code = TSDB_CODE_INVALID_DATA_FMT;
    goto _exit;
  }
  parts = tsdbFSetPartListCreate();
  if (!parts) {
    code = terrno;
    goto _exit;
  }
  ids = taosHashInit(TMAX(cJSON_GetArraySize(sets), 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false,
                     HASH_NO_LOCK);
  if (!ids) {
    code = terrno;
    goto _exit;
  }
  const cJSON* set;
  cJSON_ArrayForEach(set, sets) {
    int64_t fid = 0;
    if (!cJSON_IsObject(set) || tsdbFSetJsonInt64(cJSON_GetObjectItemCaseSensitive(set, "fid"), &fid) != 0 ||
        fid < INT32_MIN || fid > INT32_MAX) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _exit;
    }
    int32_t id = (int32_t)fid;
    if (taosHashGet(ids, &id, sizeof(id)) != NULL) {
      code = TSDB_CODE_INVALID_DATA_FMT;
      goto _exit;
    }
    code = taosHashPut(ids, &id, sizeof(id), &id, sizeof(id));
    if (code != 0) goto _exit;
    part = tsdbFSetPartitionCreate();
    if (!part) {
      code = terrno;
      goto _exit;
    }
    part->fid = fid;
    code = tsdbFSetJsonReadRanges(cJSON_GetObjectItemCaseSensitive(set, "ranges"), part);
    if (code != 0) goto _exit;
    code = TARRAY2_APPEND(parts, part);
    if (code != 0) goto _exit;
    part = NULL;
  }
  code = tsdbFSetPartListToRangeDiff(parts, ppRanges);

_exit:
  if (part) tsdbFSetPartitionClear(&part);
  if (ids) taosHashCleanup(ids);
  tsdbFSetPartListDestroy(&parts);
  tjsonDelete(root);
  return code;
}

// fset partition list
STsdbFSetPartList* tsdbFSetPartListCreate() {
  STsdbFSetPartList* pList = taosMemoryCalloc(1, sizeof(STsdbFSetPartList));
  if (pList == NULL) {
    return NULL;
  }
  TARRAY2_INIT(pList);
  return pList;
}

void tsdbFSetPartListDestroy(STsdbFSetPartList** ppList) {
  if (ppList == NULL || ppList[0] == NULL) return;

  TARRAY2_DESTROY(ppList[0], tsdbFSetPartitionClear);
  taosMemoryFree(ppList[0]);
  ppList[0] = NULL;
}

int32_t tsdbFSetPartListToRangeDiff(STsdbFSetPartList* pList, TFileSetRangeArray** ppRanges) {
  int32_t code = 0;

  TFileSetRangeArray* pDiff = taosMemoryCalloc(1, sizeof(TFileSetRangeArray));
  if (pDiff == NULL) {
    code = terrno;
    goto _err;
  }
  TARRAY2_INIT(pDiff);

  STsdbFSetPartition* part;
  TARRAY2_FOREACH(pList, part) {
    STFileSetRange* r = taosMemoryCalloc(1, sizeof(STFileSetRange));
    if (r == NULL) {
      code = terrno;
      goto _err;
    }
    int64_t maxVerValid = -1;
    int32_t typMax = TSDB_FSET_RANGE_TYP_MAX;
    for (int32_t i = 0; i < typMax; i++) {
      SVerRangeList* iList = &part->verRanges[i];
      SVersionRange  vr = {0};
      TARRAY2_FOREACH(iList, vr) {
        if (vr.maxVer < vr.minVer) {
          continue;
        }
        maxVerValid = TMAX(maxVerValid, vr.maxVer);
      }
    }
    r->fid = part->fid;
    r->sver = maxVerValid + 1;
    r->ever = VERSION_MAX;
    tsdbDebug("range diff fid:%" PRId64 ", sver:%" PRId64 ", ever:%" PRId64, part->fid, r->sver, r->ever);
    code = TARRAY2_SORT_INSERT(pDiff, r, tsdbTFileSetRangeCmprFn);
    if (code) {
      taosMemoryFree(r);
      goto _err;
    }
  }
  ppRanges[0] = pDiff;

  tsdbDebug("pDiff size:%d", TARRAY2_SIZE(pDiff));
  return 0;

_err:
  if (pDiff) {
    tsdbTFileSetRangeArrayDestroy(&pDiff);
  }
  return code;
}

// serialization
int32_t tTsdbFSetPartListDataLenCalc(STsdbFSetPartList* pList) {
  int32_t hdrLen = sizeof(int32_t);
  int32_t datLen = 0;

  int8_t  msgVer = 1;
  int32_t len = TARRAY2_SIZE(pList);
  hdrLen += sizeof(msgVer);
  hdrLen += sizeof(len);
  datLen += hdrLen;

  for (int32_t u = 0; u < len; u++) {
    STsdbFSetPartition* p = TARRAY2_GET(pList, u);
    int32_t             typMax = TSDB_FSET_RANGE_TYP_MAX;
    int32_t             uItem = 0;
    uItem += sizeof(STsdbFSetPartition);
    uItem += sizeof(typMax);

    for (int32_t i = 0; i < typMax; i++) {
      int32_t iLen = TARRAY2_SIZE(&p->verRanges[i]);
      int32_t jItem = 0;
      jItem += sizeof(SVersionRange);
      jItem += sizeof(int64_t);
      uItem += sizeof(iLen) + jItem * iLen;
    }
    datLen += uItem;
  }
  return datLen;
}

static int32_t tSerializeTsdbFSetPartList(void* buf, int32_t bufLen, STsdbFSetPartList* pList, int32_t* encodeSize) {
  SEncoder encoder = {0};
  int8_t   reserved8 = 0;
  int16_t  reserved16 = 0;
  int64_t  reserved64 = 0;
  int8_t   msgVer = TSDB_SNAP_MSG_VER;
  int32_t  len = TARRAY2_SIZE(pList);
  int32_t  code = 0;

  tEncoderInit(&encoder, buf, bufLen);
  if ((code = tStartEncode(&encoder))) goto _exit;
  if ((code = tEncodeI8(&encoder, msgVer))) goto _exit;
  if ((code = tEncodeI32(&encoder, len))) goto _exit;

  for (int32_t u = 0; u < len; u++) {
    STsdbFSetPartition* p = TARRAY2_GET(pList, u);
    if ((code = tEncodeI64(&encoder, p->fid))) goto _exit;
    if ((code = tEncodeI8(&encoder, p->stat))) goto _exit;
    if ((code = tEncodeI8(&encoder, reserved8))) goto _exit;
    if ((code = tEncodeI16(&encoder, reserved16))) goto _exit;

    int32_t typMax = TSDB_FSET_RANGE_TYP_MAX;
    if ((code = tEncodeI32(&encoder, typMax))) goto _exit;

    for (int32_t i = 0; i < typMax; i++) {
      SVerRangeList* iList = &p->verRanges[i];
      int32_t        iLen = TARRAY2_SIZE(iList);

      if ((code = tEncodeI32(&encoder, iLen))) goto _exit;
      for (int32_t j = 0; j < iLen; j++) {
        SVersionRange r = TARRAY2_GET(iList, j);
        if ((code = tEncodeI64(&encoder, r.minVer))) goto _exit;
        if ((code = tEncodeI64(&encoder, r.maxVer))) goto _exit;
        if ((code = tEncodeI64(&encoder, reserved64))) goto _exit;
      }
    }
  }

  tEndEncode(&encoder);

  if (encodeSize) {
    encodeSize[0] = encoder.pos;
  }

_exit:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeTsdbFSetPartList(void* buf, int32_t bufLen, STsdbFSetPartList* pList) {
  SDecoder decoder = {0};
  int8_t   reserved8 = 0;
  int16_t  reserved16 = 0;
  int64_t  reserved64 = 0;
  int32_t  code = 0;

  STsdbFSetPartition* p = NULL;

  tDecoderInit(&decoder, buf, bufLen);
  int8_t  msgVer = 0;
  int32_t len = 0;
  if ((code = tStartDecode(&decoder))) goto _err;
  if ((code = tDecodeI8(&decoder, &msgVer))) goto _err;
  if (msgVer != TSDB_SNAP_MSG_VER) {
    code = TSDB_CODE_INVALID_MSG;
    goto _err;
  }
  if ((code = tDecodeI32(&decoder, &len))) goto _err;
  // each partition needs at least fid(8)+stat(1)+rsvd8(1)+rsvd16(2)+typMax(4) bytes
  if (len < 0 || (int64_t)len * 16 > (int64_t)(decoder.size - decoder.pos)) {
    code = TSDB_CODE_INVALID_MSG;
    goto _err;
  }

  for (int32_t u = 0; u < len; u++) {
    p = tsdbFSetPartitionCreate();
    if (p == NULL) {
      code = terrno;
      goto _err;
    }

    if ((code = tDecodeI64(&decoder, &p->fid))) goto _err;
    if ((code = tDecodeI8(&decoder, &p->stat))) goto _err;
    if ((code = tDecodeI8(&decoder, &reserved8))) goto _err;
    if ((code = tDecodeI16(&decoder, &reserved16))) goto _err;

    int32_t typMax = 0;
    if ((code = tDecodeI32(&decoder, &typMax))) goto _err;
    // verRanges[] has exactly TSDB_FSET_RANGE_TYP_MAX slots
    if (typMax < 0 || typMax > TSDB_FSET_RANGE_TYP_MAX) {
      code = TSDB_CODE_INVALID_MSG;
      goto _err;
    }

    for (int32_t i = 0; i < typMax; i++) {
      SVerRangeList* iList = &p->verRanges[i];
      int32_t        iLen = 0;
      if ((code = tDecodeI32(&decoder, &iLen))) goto _err;
      // each range is 3 * int64
      if (iLen < 0 || (int64_t)iLen * 24 > (int64_t)(decoder.size - decoder.pos)) {
        code = TSDB_CODE_INVALID_MSG;
        goto _err;
      }
      for (int32_t j = 0; j < iLen; j++) {
        SVersionRange r = {0};
        if ((code = tDecodeI64(&decoder, &r.minVer))) goto _err;
        if ((code = tDecodeI64(&decoder, &r.maxVer))) goto _err;
        if ((code = tDecodeI64(&decoder, &reserved64))) goto _err;
        if ((code = TARRAY2_APPEND(iList, r))) goto _err;
      }
    }
    if ((code = TARRAY2_APPEND(pList, p))) goto _err;
    p = NULL;
  }

  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;

_err:
  if (p) {
    tsdbFSetPartitionClear(&p);
  }
  tDecoderClear(&decoder);
  return code;
}

// fs state
static STsdbFSetPartList* tsdbSnapGetFSetPartList(STFileSystem* fs) {
  STsdbFSetPartList* pList = tsdbFSetPartListCreate();
  if (pList == NULL) {
    return NULL;
  }

  int32_t code = 0;
  (void)taosThreadMutexLock(&fs->tsdb->mutex);
  STFileSet* fset;
  TARRAY2_FOREACH(fs->fSetArr, fset) {
    STsdbFSetPartition* pItem = NULL;
    code = tsdbTFileSetToFSetPartition(fset, &pItem);
    if (code) {
      terrno = code;
      break;
    }
    code = TARRAY2_SORT_INSERT(pList, pItem, tsdbFSetPartCmprFn);
    if (code) {
      terrno = code;
      break;
    }
  }
  (void)taosThreadMutexUnlock(&fs->tsdb->mutex);

  if (code) {
    TARRAY2_DESTROY(pList, tsdbFSetPartitionClear);
    taosMemoryFree(pList);
    pList = NULL;
  }
  return pList;
}

ETsdbFsState tsdbSnapGetFsState(SVnode* pVnode) { return pVnode->pTsdb->pFS->fsstate; }

// description
typedef struct STsdbPartitionInfo {
  int32_t            vgId;
  int32_t            tsdbMaxCnt;
  int32_t            subTyps[TSDB_RETENTION_MAX];
  STsdbFSetPartList* pLists[TSDB_RETENTION_MAX];
} STsdbPartitionInfo;

static int32_t tsdbPartitionInfoInit(SVnode* pVnode, STsdbPartitionInfo* pInfo) {
  int32_t subTyps[TSDB_RETENTION_MAX] = {SNAP_DATA_TSDB, SNAP_DATA_RSMA1, SNAP_DATA_RSMA2};
  pInfo->vgId = TD_VID(pVnode);
  pInfo->tsdbMaxCnt = 1;

  if (!(sizeof(pInfo->subTyps) == sizeof(subTyps))) {
    return TSDB_CODE_INVALID_PARA;
  }
  memcpy(pInfo->subTyps, (char*)subTyps, sizeof(subTyps));

  // fset partition list
  memset(pInfo->pLists, 0, sizeof(pInfo->pLists[0]) * TSDB_RETENTION_MAX);
  for (int32_t j = 0; j < pInfo->tsdbMaxCnt; ++j) {
    STsdb* pTsdb = SMA_RSMA_GET_TSDB(pVnode, j);
    pInfo->pLists[j] = tsdbSnapGetFSetPartList(pTsdb->pFS);
    if (pInfo->pLists[j] == NULL) {
      return terrno;
    }
  }
  return 0;
}

static void tsdbPartitionInfoClear(STsdbPartitionInfo* pInfo) {
  for (int32_t j = 0; j < pInfo->tsdbMaxCnt; ++j) {
    if (pInfo->pLists[j] == NULL) continue;
    tsdbFSetPartListDestroy(&pInfo->pLists[j]);
  }
}

static int32_t tsdbPartitionInfoEstSize(STsdbPartitionInfo* pInfo) {
  int32_t dataLen = 0;
  for (int32_t j = 0; j < pInfo->tsdbMaxCnt; ++j) {
    dataLen += sizeof(SSyncTLV);  // subTyps[j]
    dataLen += tTsdbFSetPartListDataLenCalc(pInfo->pLists[j]);
  }
  return dataLen;
}

static int32_t tsdbPartitionInfoSerialize(STsdbPartitionInfo* pInfo, uint8_t* buf, int32_t bufLen) {
  int32_t tlen = 0;
  int32_t offset = 0;
  for (int32_t j = 0; j < pInfo->tsdbMaxCnt; ++j) {
    SSyncTLV* pSubHead = (void*)((char*)buf + offset);
    int32_t   valOffset = offset + sizeof(*pSubHead);
    int32_t   code = tSerializeTsdbFSetPartList(pSubHead->val, bufLen - valOffset, pInfo->pLists[j], &tlen);
    if (code) {
      tsdbError("vgId:%d, failed to serialize fset partition list of tsdb %d since %s", pInfo->vgId, j, terrstr());
      return code;
    }
    pSubHead->typ = pInfo->subTyps[j];
    pSubHead->len = tlen;
    offset += sizeof(*pSubHead) + tlen;
  }
  return offset;
}

// tsdb replication opts
static int32_t tTsdbRepOptsDataLenCalc(STsdbRepOpts* pInfo) {
  int32_t hdrLen = sizeof(int32_t);
  int32_t datLen = 0;

  int8_t  msgVer = 0;
  int64_t reserved64 = 0;
  int16_t format = 0;
  hdrLen += sizeof(msgVer);
  datLen += hdrLen;
  datLen += sizeof(format);
  datLen += sizeof(reserved64);
  datLen += sizeof(*pInfo);
  return datLen;
}

int32_t tSerializeTsdbRepOpts(void* buf, int32_t bufLen, STsdbRepOpts* pOpts) {
  int32_t  code = 0;
  SEncoder encoder = {0};
  int64_t  reserved64 = 0;
  int8_t   msgVer = TSDB_SNAP_MSG_VER;

  tEncoderInit(&encoder, buf, bufLen);

  if ((code = tStartEncode(&encoder))) goto _err;
  if ((code = tEncodeI8(&encoder, msgVer))) goto _err;
  int16_t format = pOpts->format;
  if ((code = tEncodeI16(&encoder, format))) goto _err;
  if ((code = tEncodeI64(&encoder, reserved64))) goto _err;

  tEndEncode(&encoder);
  int32_t tlen = encoder.pos;
  tEncoderClear(&encoder);
  return tlen;

_err:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeTsdbRepOpts(void* buf, int32_t bufLen, STsdbRepOpts* pOpts) {
  int32_t  code;
  SDecoder decoder = {0};
  int64_t  reserved64 = 0;
  int8_t   msgVer = 0;

  tDecoderInit(&decoder, buf, bufLen);

  if ((code = tStartDecode(&decoder))) goto _err;
  if ((code = tDecodeI8(&decoder, &msgVer))) goto _err;
  if (msgVer != TSDB_SNAP_MSG_VER) {
    code = TSDB_CODE_INVALID_MSG;
    goto _err;
  }
  int16_t format = 0;
  if ((code = tDecodeI16(&decoder, &format))) goto _err;
  pOpts->format = format;
  if ((code = tDecodeI64(&decoder, &reserved64))) goto _err;

  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;

_err:
  tDecoderClear(&decoder);
  return code;
}

static int32_t tsdbRepOptsEstSize(STsdbRepOpts* pOpts) {
  int32_t dataLen = 0;
  dataLen += sizeof(SSyncTLV);
  dataLen += tTsdbRepOptsDataLenCalc(pOpts);
  return dataLen;
}

static int32_t tsdbRepOptsSerialize(STsdbRepOpts* pOpts, void* buf, int32_t bufLen) {
  SSyncTLV* pSubHead = buf;
  int32_t   offset = 0;
  int32_t   tlen = 0;
  if ((tlen = tSerializeTsdbRepOpts(pSubHead->val, bufLen, pOpts)) < 0) {
    return tlen;
  }
  pSubHead->typ = SNAP_DATA_RAW;
  pSubHead->len = tlen;
  offset += sizeof(*pSubHead) + tlen;
  return offset;
}

// Iterate the sub-fields of a snapshot-info SSyncTLV. pHead->len is the byte length of pHead->val and
// *pOffset is the cursor into it (start with 0). On return *ppField is the next sub-field, or NULL when
// the walk is complete. Every length is validated against pHead->len so a malformed blob can neither
// read out of bounds nor stall the loop (progress is always >= sizeof(SSyncTLV)).
int32_t tsdbSnapTlvNext(const SSyncTLV* pHead, int64_t* pOffset, const SSyncTLV** ppField) {
  *ppField = NULL;
  if (pHead == NULL || pOffset == NULL || pHead->len < 0 || *pOffset < 0) {
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  int64_t total = pHead->len;
  if (*pOffset + (int64_t)sizeof(SSyncTLV) >= total) {
    return 0;  // no more complete sub-fields
  }
  const SSyncTLV* pField = (const void*)(pHead->val + *pOffset);
  if (pField->len < 0 || (int64_t)pField->len > total - *pOffset - (int64_t)sizeof(SSyncTLV)) {
    tsdbError("invalid snapshot info sub-field len:%d typ:%d offset:%" PRId64 " total:%" PRId64, pField->len,
              pField->typ, *pOffset, total);
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  *pOffset += (int64_t)sizeof(SSyncTLV) + pField->len;
  *ppField = pField;
  return 0;
}

// snap info
static int32_t tsdbSnapPrepDealWithSnapInfo(SVnode* pVnode, SSnapshot* pSnap, STsdbRepOpts* pInfo) {
  if (!pSnap->data) {
    return 0;
  }
  int32_t code = 0;

  SSyncTLV* pHead = (void*)pSnap->data;
  int64_t   offset = 0;

  for (;;) {
    const SSyncTLV* pField = NULL;
    code = tsdbSnapTlvNext(pHead, &offset, &pField);
    if (code) {
      tsdbError("vgId:%d, invalid snap info TLV since %s", TD_VID(pVnode), tstrerror(code));
      return code;
    }
    if (pField == NULL) break;
    void*   buf = (void*)pField->val;
    int32_t bufLen = pField->len;

    switch (pField->typ) {
      case SNAP_DATA_TSDB:
      case SNAP_DATA_RSMA1:
      case SNAP_DATA_RSMA2: {
      } break;
      case SNAP_DATA_RAW: {
        code = tDeserializeTsdbRepOpts(buf, bufLen, pInfo);
        if (code < 0) {
          tsdbError("vgId:%d, failed to deserialize tsdb rep opts since %s", TD_VID(pVnode), terrstr());
          return code;
        }
      } break;
      default:
        code = TSDB_CODE_INVALID_MSG;
        tsdbError("vgId:%d, unexpected subfield type of snap info. typ:%d", TD_VID(pVnode), pField->typ);
        return code;
    }
  }

  return code;
}

int32_t tsdbSnapPrepDescription(SVnode* pVnode, SSnapshot* pSnap) {
  STsdbPartitionInfo  partitionInfo = {0};
  int                 code = 0;
  STsdbPartitionInfo* pInfo = &partitionInfo;

  code = tsdbPartitionInfoInit(pVnode, pInfo);
  if (code) {
    goto _out;
  }

  // deal with snap info for reply
  STsdbRepOpts opts = {.format = TSDB_SNAP_REP_FMT_RAW};
  if (pSnap->type == TDMT_SYNC_PREP_SNAPSHOT_REPLY) {
    STsdbRepOpts leaderOpts = {0};
    if ((code = tsdbSnapPrepDealWithSnapInfo(pVnode, pSnap, &leaderOpts)) < 0) {
      tsdbError("vgId:%d, failed to deal with snap info for reply since %s", TD_VID(pVnode), terrstr());
      goto _out;
    }
    opts.format = TMIN(opts.format, leaderOpts.format);
  }

  // Remember the negotiated format before any MEDIUM override below. A MEDIUM decision is only
  // usable together with a non-empty follower file list, so this value is the fallback when the
  // file list turns out to be empty.
  ETsdbRepFmt origFormat = opts.format;

  if (pSnap->state == SYNC_FSM_STATE_INCOMPLETE) {
    // DEFAULT selects the row-by-row reader even when RAW was negotiated.
    opts.format = tsSnapshotMediumOnIncomplete ? TSDB_SNAP_REP_FMT_MEDIUM : TSDB_SNAP_REP_FMT_DEFAULT;
    tsdbInfo("vgId:%d, snap prep: FSM incomplete, snapshotMediumOnIncomplete:%d, format:%d",
             TD_VID(pVnode), tsSnapshotMediumOnIncomplete, opts.format);
  } else if (tsSnapshotMediumOnLag && pSnap->type == TDMT_SYNC_PREP_SNAPSHOT_REPLY &&
             pSnap->lastApplyIndex >= 0) {
    // snapshotMediumOnLag: a follower that owns committed data (lastApplyIndex >= 0, i.e. the
    // follower is neither new nor empty) but has fallen behind used to be replicated row by row
    // (NORMAL). With this parameter enabled the follower asks for file-level MEDIUM replication
    // instead, so only the file delta is transferred. Notes:
    //   1) only the REPLY side can drive the leader's mode, and only the REPLY side carries the
    //      follower file list that the leader needs to open its MEDIUM reader, see
    //      vnodeSnapReaderDealWithSnapInfo();
    //   2) an empty follower (lastApplyIndex < 0) still uses RAW, an INCOMPLETE FSM is handled by
    //      the branch above;
    //   3) if the resulting file list turns out to be empty, the decision is reverted below.
    opts.format = TSDB_SNAP_REP_FMT_MEDIUM;
    tsdbInfo("vgId:%d, snap prep: snapshotMediumOnLag enabled, switching to MEDIUM format. lastApplyIndex:%" PRId64,
             TD_VID(pVnode), (int64_t)pSnap->lastApplyIndex);
  }

  // Build file list for MEDIUM mode
  SMediumSnapFileList mediumFileList = {0};
  int32_t            mediumFileListLen = 0;
  if (opts.format == TSDB_SNAP_REP_FMT_MEDIUM) {
    int32_t code2 = tsdbBuildMediumSnapFileList(pVnode->pTsdb, &mediumFileList);
    if (code2 == 0 && mediumFileList.nFiles > 0) {
      mediumFileListLen = tSerializeSMediumSnapFileList(NULL, 0, &mediumFileList);
      if (mediumFileListLen < 0) mediumFileListLen = 0;
    }

    if (mediumFileListLen == 0) {
      // MEDIUM replication cannot start without a follower file list: the leader opens its MEDIUM
      // reader from the SNAP_DATA_MEDIUM TLV of this reply (vnodeSnapshot.c, SNAP_DATA_MEDIUM case)
      // and aborts the snapshot when that TLV is missing. Fall back to the negotiated format so
      // that the snapshot still completes, i.e. the behaviour degrades to the one used before the
      // MEDIUM decision was taken.
      opts.format = origFormat;
      tsdbWarn("vgId:%d, snap prep: medium file list is empty, fall back to format:%d", TD_VID(pVnode),
               origFormat);
    }
  }

  // info data realloc
  const int32_t headLen = sizeof(SSyncTLV);
  int32_t       bufLen = headLen;
  bufLen += tsdbPartitionInfoEstSize(pInfo);
  bufLen += tsdbRepOptsEstSize(&opts);
  if (mediumFileListLen > 0) {
    bufLen += sizeof(SSyncTLV) + mediumFileListLen;
  }
  if ((code = syncSnapInfoDataRealloc(pSnap, bufLen)) != 0) {
    tsdbError("vgId:%d, failed to realloc memory for data of snap info. bytes:%d", TD_VID(pVnode), bufLen);
    goto _out;
  }

  // serialization
  char*   buf = (void*)pSnap->data;
  int32_t offset = headLen;
  int32_t tlen = 0;

  if ((tlen = tsdbPartitionInfoSerialize(pInfo, (uint8_t*)(buf + offset), bufLen - offset)) < 0) {
    code = tlen;
    tsdbError("vgId:%d, failed to serialize tsdb partition info since %s", TD_VID(pVnode), terrstr());
    goto _out;
  }
  offset += tlen;

  if ((tlen = tsdbRepOptsSerialize(&opts, buf + offset, bufLen - offset)) < 0) {
    code = tlen;
    tsdbError("vgId:%d, failed to serialize tsdb rep opts since %s", TD_VID(pVnode), terrstr());
    goto _out;
  }
  offset += tlen;

  // serialize MEDIUM file list as TLV sub-field
  if (mediumFileListLen > 0) {
    SSyncTLV *pSubHead = (SSyncTLV *)(buf + offset);
    tlen = tSerializeSMediumSnapFileList(pSubHead->val, bufLen - offset - sizeof(SSyncTLV), &mediumFileList);
    if (tlen < 0) {
      code = tlen;
      tsdbError("vgId:%d, failed to serialize medium file list since %s", TD_VID(pVnode), terrstr());
      goto _out;
    }
    pSubHead->typ = SNAP_DATA_MEDIUM;
    pSubHead->len = tlen;
    offset += sizeof(SSyncTLV) + tlen;
  }

  // set header of info data
  SSyncTLV* pHead = pSnap->data;
  pHead->typ = pSnap->type;
  pHead->len = offset - headLen;

  tsdbInfo("vgId:%d, tsdb snap info prepared. type:%s, val length:%d", TD_VID(pVnode), TMSG_INFO(pHead->typ),
           pHead->len);

_out:
  taosMemoryFreeClear(mediumFileList.aFiles);
  tsdbPartitionInfoClear(pInfo);
  return code;
}

int32_t tSerializeSMediumSnapFileList(void *buf, int32_t bufLen, SMediumSnapFileList *pList) {
  int32_t  code = 0;
  SEncoder encoder = {0};

  tEncoderInit(&encoder, buf, bufLen);

  if ((code = tStartEncode(&encoder))) goto _err;
  if ((code = tEncodeI32(&encoder, pList->nFiles))) goto _err;
  for (int32_t i = 0; i < pList->nFiles; i++) {
    SMediumSnapFileInfo *pFile = &pList->aFiles[i];
    if ((code = tEncodeI32(&encoder, pFile->fid))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->ftype))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->level))) goto _err;
    if ((code = tEncodeI64(&encoder, pFile->minVer))) goto _err;
    if ((code = tEncodeI64(&encoder, pFile->maxVer))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->lcn))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->mid))) goto _err;
    if ((code = tEncodeI64(&encoder, pFile->cid))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->diskLevel))) goto _err;
    if ((code = tEncodeI32(&encoder, pFile->diskId))) goto _err;
    if ((code = tEncodeI64(&encoder, pFile->size))) goto _err;
    if ((code = tEncodeI8(&encoder, pFile->missing))) goto _err;
  }

  tEndEncode(&encoder);
  int32_t tlen = encoder.pos;
  tEncoderClear(&encoder);
  return tlen;

_err:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSMediumSnapFileList(void *buf, int32_t bufLen, SMediumSnapFileList *pList) {
  int32_t  code = 0;
  SDecoder decoder = {0};

  tDecoderInit(&decoder, buf, bufLen);

  if ((code = tStartDecode(&decoder))) goto _err;
  if ((code = tDecodeI32(&decoder, &pList->nFiles))) goto _err;

  if (pList->nFiles > 0) {
    pList->aFiles = taosMemoryCalloc(pList->nFiles, sizeof(SMediumSnapFileInfo));
    if (pList->aFiles == NULL) {
      code = terrno;
      goto _err;
    }
    for (int32_t i = 0; i < pList->nFiles; i++) {
      SMediumSnapFileInfo *pFile = &pList->aFiles[i];
      if ((code = tDecodeI32(&decoder, &pFile->fid))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->ftype))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->level))) goto _err;
      if ((code = tDecodeI64(&decoder, &pFile->minVer))) goto _err;
      if ((code = tDecodeI64(&decoder, &pFile->maxVer))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->lcn))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->mid))) goto _err;
      if ((code = tDecodeI64(&decoder, &pFile->cid))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->diskLevel))) goto _err;
      if ((code = tDecodeI32(&decoder, &pFile->diskId))) goto _err;
      if ((code = tDecodeI64(&decoder, &pFile->size))) goto _err;
      if ((code = tDecodeI8(&decoder, &pFile->missing))) goto _err;
    }
  } else {
    pList->aFiles = NULL;
  }

  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;

_err:
  tDecoderClear(&decoder);
  return code;
}

int32_t tSerializeSMediumSnapFileHdr(void *buf, int32_t bufLen, SMediumSnapFileHdr *pHdr) {
  int32_t  code = 0;
  SEncoder encoder = {0};

  tEncoderInit(&encoder, buf, bufLen);

  if ((code = tStartEncode(&encoder))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.fid))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.ftype))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.level))) goto _err;
  if ((code = tEncodeI64(&encoder, pHdr->fileInfo.minVer))) goto _err;
  if ((code = tEncodeI64(&encoder, pHdr->fileInfo.maxVer))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.lcn))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.mid))) goto _err;
  if ((code = tEncodeI64(&encoder, pHdr->fileInfo.cid))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.diskLevel))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->fileInfo.diskId))) goto _err;
  if ((code = tEncodeI64(&encoder, pHdr->fileInfo.size))) goto _err;
  if ((code = tEncodeI8(&encoder, pHdr->fileInfo.missing))) goto _err;
  if ((code = tEncodeI32(&encoder, pHdr->opType))) goto _err;

  tEndEncode(&encoder);
  int32_t tlen = encoder.pos;
  tEncoderClear(&encoder);
  return tlen;

_err:
  tEncoderClear(&encoder);
  return code;
}

int32_t tDeserializeSMediumSnapFileHdr(void *buf, int32_t bufLen, SMediumSnapFileHdr *pHdr) {
  int32_t  code = 0;
  SDecoder decoder = {0};

  tDecoderInit(&decoder, buf, bufLen);

  if ((code = tStartDecode(&decoder))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.fid))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.ftype))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.level))) goto _err;
  if ((code = tDecodeI64(&decoder, &pHdr->fileInfo.minVer))) goto _err;
  if ((code = tDecodeI64(&decoder, &pHdr->fileInfo.maxVer))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.lcn))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.mid))) goto _err;
  if ((code = tDecodeI64(&decoder, &pHdr->fileInfo.cid))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.diskLevel))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->fileInfo.diskId))) goto _err;
  if ((code = tDecodeI64(&decoder, &pHdr->fileInfo.size))) goto _err;
  if ((code = tDecodeI8(&decoder, &pHdr->fileInfo.missing))) goto _err;
  if ((code = tDecodeI32(&decoder, &pHdr->opType))) goto _err;

  tEndDecode(&decoder);
  tDecoderClear(&decoder);
  return 0;

_err:
  tDecoderClear(&decoder);
  return code;
}
