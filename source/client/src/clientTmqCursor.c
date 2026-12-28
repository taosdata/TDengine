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

#include "clientTmqCursor.h"

#include <string.h>

#include "clientTmq.h"
#include "taoserror.h"
#include "tcrc32c.h"
#include "tutil.h"

enum {
  TMQ_COMMIT_CURSOR_FORMAT_VERSION = 1,
  TMQ_COMMIT_CURSOR_HEADER_LEN = 20,
  TMQ_COMMIT_CURSOR_CRC_LEN = 4,
  TMQ_COMMIT_CURSOR_FIXED_LEN = 24,
};

static uint8_t* tmqCursorPutU16(uint8_t* dst, uint16_t value) {
  dst[0] = (uint8_t)(value >> 8);
  dst[1] = (uint8_t)value;
  return dst + 2;
}

static uint8_t* tmqCursorPutU32(uint8_t* dst, uint32_t value) {
  dst[0] = (uint8_t)(value >> 24);
  dst[1] = (uint8_t)(value >> 16);
  dst[2] = (uint8_t)(value >> 8);
  dst[3] = (uint8_t)value;
  return dst + 4;
}

static uint8_t* tmqCursorPutI32(uint8_t* dst, int32_t value) {
  return tmqCursorPutU32(dst, (uint32_t)value);
}

static uint8_t* tmqCursorPutI64(uint8_t* dst, int64_t value) {
  uint64_t uvalue = (uint64_t)value;
  dst[0] = (uint8_t)(uvalue >> 56);
  dst[1] = (uint8_t)(uvalue >> 48);
  dst[2] = (uint8_t)(uvalue >> 40);
  dst[3] = (uint8_t)(uvalue >> 32);
  dst[4] = (uint8_t)(uvalue >> 24);
  dst[5] = (uint8_t)(uvalue >> 16);
  dst[6] = (uint8_t)(uvalue >> 8);
  dst[7] = (uint8_t)uvalue;
  return dst + 8;
}

static uint16_t tmqCursorGetU16(const uint8_t* src) {
  return (uint16_t)(((uint16_t)src[0] << 8) | src[1]);
}

static uint32_t tmqCursorGetU32(const uint8_t* src) {
  return ((uint32_t)src[0] << 24) | ((uint32_t)src[1] << 16) |
         ((uint32_t)src[2] << 8) | src[3];
}

static int32_t tmqCursorGetI32(const uint8_t* src) {
  return (int32_t)tmqCursorGetU32(src);
}

static int64_t tmqCursorGetI64(const uint8_t* src) {
  uint64_t value = ((uint64_t)src[0] << 56) | ((uint64_t)src[1] << 48) |
                   ((uint64_t)src[2] << 40) | ((uint64_t)src[3] << 32) |
                   ((uint64_t)src[4] << 24) | ((uint64_t)src[5] << 16) |
                   ((uint64_t)src[6] << 8) | src[7];
  return (int64_t)value;
}

static bool tmqCursorHasRemaining(int32_t offset, int32_t length,
                                  int32_t need) {
  return offset >= 0 && need >= 0 && offset <= length && need <= length - offset;
}

static bool tmqCursorPrimaryKeyTypeValid(int8_t type) {
  return tTqOffsetPrimaryKeyTypeValid(type);
}

static int32_t tmqCursorCopyString(char* dst, int32_t dstLen,
                                   const uint8_t* src, int32_t srcLen) {
  if (dst == NULL || src == NULL || dstLen <= 0 || srcLen <= 0 ||
      srcLen >= dstLen || memchr(src, '\0', srcLen) != NULL) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  (void)memcpy(dst, src, srcLen);
  dst[srcLen] = '\0';
  return TSDB_CODE_SUCCESS;
}

static int32_t tmqCursorOffsetSize(const STqOffsetVal* offset,
                                  int32_t* encodedLen) {
  if (offset == NULL || encodedLen == NULL) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  if (offset->type == TMQ_OFFSET__LOG) {
    *encodedLen = 9;
    return TSDB_CODE_SUCCESS;
  }
  if (offset->type != TMQ_OFFSET__SNAPSHOT_DATA &&
      offset->type != TMQ_OFFSET__SNAPSHOT_META) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  if (!tmqCursorPrimaryKeyTypeValid(offset->primaryKey.type)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  if (IS_VAR_DATA_TYPE(offset->primaryKey.type)) {
    if (offset->primaryKey.nData < 0 ||
        (offset->primaryKey.nData > 0 && offset->primaryKey.pData == NULL)) {
      return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    }
    if (offset->primaryKey.nData > TMQ_COMMIT_CURSOR_MAX_LEN) {
      return TSDB_CODE_TMQ_INVALID_DATA;
    }
    *encodedLen = 18 + 4 + offset->primaryKey.nData;
  } else {
    *encodedLen = 18 + 8;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tmqCursorEncodeOffset(const STqOffsetVal* offset, uint8_t* dst,
                                    int32_t dstLen, int32_t* encodedLen) {
  if (offset == NULL || dst == NULL || encodedLen == NULL ||
      dstLen <= 0) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  int32_t required = 0;
  int32_t code = tmqCursorOffsetSize(offset, &required);
  if (code != TSDB_CODE_SUCCESS || required > dstLen) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  uint8_t* p = dst;
  *p++ = (uint8_t)offset->type;
  if (offset->type == TMQ_OFFSET__LOG) {
    p = tmqCursorPutI64(p, offset->version);
  } else {
    p = tmqCursorPutI64(p, offset->uid);
    p = tmqCursorPutI64(p, offset->ts);
    *p++ = (uint8_t)offset->primaryKey.type;
    if (IS_VAR_DATA_TYPE(offset->primaryKey.type)) {
      p = tmqCursorPutU32(p, (uint32_t)offset->primaryKey.nData);
      if (offset->primaryKey.nData > 0) {
        p = (uint8_t*)memcpy(p, offset->primaryKey.pData,
                            offset->primaryKey.nData) +
            offset->primaryKey.nData;
      }
    } else {
      p = tmqCursorPutI64(
          p, VALUE_GET_TRIVIAL_DATUM(&offset->primaryKey));
    }
  }
  *encodedLen = (int32_t)(p - dst);
  return TSDB_CODE_SUCCESS;
}

static int32_t tmqCursorDecodeOffset(const uint8_t* src, int32_t srcLen,
                                    STqOffsetVal* offset) {
  if (src == NULL || offset == NULL || srcLen < 1) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  int32_t offsetType = src[0];
  if (offsetType == TMQ_OFFSET__LOG) {
    if (srcLen != 9) {
      return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    }
    offset->type = (int8_t)offsetType;
    offset->version = tmqCursorGetI64(src + 1);
    return TSDB_CODE_SUCCESS;
  }
  if (offsetType != TMQ_OFFSET__SNAPSHOT_DATA &&
      offsetType != TMQ_OFFSET__SNAPSHOT_META) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  offset->type = (int8_t)offsetType;
  int32_t pos = 1;
  if (!tmqCursorHasRemaining(pos, srcLen, 8 + 8 + 1)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  offset->uid = tmqCursorGetI64(src + pos);
  pos += 8;
  offset->ts = tmqCursorGetI64(src + pos);
  pos += 8;
  offset->primaryKey.type = (int8_t)src[pos++];
  if (!tmqCursorPrimaryKeyTypeValid(offset->primaryKey.type)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  if (IS_VAR_DATA_TYPE(offset->primaryKey.type)) {
    if (!tmqCursorHasRemaining(pos, srcLen, 4)) {
      return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    }
    uint32_t dataLen = tmqCursorGetU32(src + pos);
    pos += 4;
    if (dataLen > (uint32_t)(srcLen - pos)) {
      return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    }
    if (dataLen > 0) {
      offset->primaryKey.pData = taosMemoryMalloc(dataLen);
      if (offset->primaryKey.pData == NULL) {
        return terrno;
      }
      (void)memcpy(offset->primaryKey.pData, src + pos, dataLen);
    }
    offset->primaryKey.nData = (int32_t)dataLen;
    pos += (int32_t)dataLen;
  } else {
    if (!tmqCursorHasRemaining(pos, srcLen, 8)) {
      tOffsetDestroy(offset);
      return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
    }
    VALUE_GET_TRIVIAL_DATUM(&offset->primaryKey) =
        tmqCursorGetI64(src + pos);
    pos += 8;
  }
  if (pos != srcLen) {
    tOffsetDestroy(offset);
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tmqEncodeCommitCursor(const SMqCommitCursor* cursor, uint8_t** encoded,
                              int32_t* encodedLen) {
  if (cursor == NULL || encoded == NULL || encodedLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *encoded = NULL;
  *encodedLen = 0;

  int32_t topicLen = (int32_t)strlen(cursor->topic);
  int32_t groupLen = (int32_t)strlen(cursor->group);
  if (topicLen <= 0 || groupLen <= 0 ||
      topicLen >= TSDB_TOPIC_FNAME_LEN ||
      groupLen >= TSDB_CGROUP_LEN) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  int32_t offsetLen = 0;
  int32_t code = tmqCursorOffsetSize(&cursor->offset, &offsetLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  uint8_t* offsetBuf = taosMemoryMalloc(offsetLen);
  if (offsetBuf == NULL) {
    return terrno;
  }
  code = tmqCursorEncodeOffset(&cursor->offset, offsetBuf, offsetLen,
                              &offsetLen);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(offsetBuf);
    return code;
  }

  int64_t bodyLen64 = 4LL + topicLen + 4LL + groupLen + 8 + 4 + 4 + 4 +
                      offsetLen;
  if (bodyLen64 <= 0 ||
      bodyLen64 > TMQ_COMMIT_CURSOR_MAX_LEN - TMQ_COMMIT_CURSOR_FIXED_LEN) {
    taosMemoryFree(offsetBuf);
    return TSDB_CODE_TMQ_INVALID_DATA;
  }
  int32_t bodyLen = (int32_t)bodyLen64;
  int32_t totalLen = TMQ_COMMIT_CURSOR_FIXED_LEN + bodyLen;

  uint8_t* buf = taosMemoryCalloc(1, totalLen);
  if (buf == NULL) {
    taosMemoryFree(offsetBuf);
    return terrno;
  }

  uint8_t* p = buf;
  *p++ = 'T';
  *p++ = 'M';
  *p++ = 'Q';
  *p++ = '1';
  p = tmqCursorPutU16(p, TMQ_COMMIT_CURSOR_FORMAT_VERSION);
  p = tmqCursorPutU16(p, TMQ_COMMIT_CURSOR_HEADER_LEN);
  p = tmqCursorPutU32(p, 0);
  p = tmqCursorPutU32(p, TQ_OFFSET_VERSION);
  p = tmqCursorPutU32(p, (uint32_t)bodyLen);

  p = tmqCursorPutU32(p, (uint32_t)topicLen);
  p = (uint8_t*)memcpy(p, cursor->topic, topicLen) + topicLen;
  p = tmqCursorPutU32(p, (uint32_t)groupLen);
  p = (uint8_t*)memcpy(p, cursor->group, groupLen) + groupLen;
  p = tmqCursorPutI64(p, cursor->consumerId);
  p = tmqCursorPutI32(p, cursor->vgId);
  p = tmqCursorPutI32(p, cursor->epoch);
  p = tmqCursorPutU32(p, (uint32_t)offsetLen);
  p = (uint8_t*)memcpy(p, offsetBuf, offsetLen) + offsetLen;

  uint32_t checksum = crc32c_sf(0, buf, (size_t)(p - buf));
  (void)tmqCursorPutU32(p, checksum);

  taosMemoryFree(offsetBuf);
  *encoded = buf;
  *encodedLen = totalLen;
  return TSDB_CODE_SUCCESS;
}

int32_t tmqDecodeCommitCursor(const void* encoded, int32_t encodedLen,
                              SMqCommitCursor* cursor) {
  if (encoded == NULL || cursor == NULL || encodedLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (encodedLen > TMQ_COMMIT_CURSOR_MAX_LEN ||
      encodedLen < TMQ_COMMIT_CURSOR_FIXED_LEN) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  const uint8_t* buf = (const uint8_t*)encoded;
  if (memcmp(buf, "TMQ1", 4) != 0 ||
      tmqCursorGetU16(buf + 4) != TMQ_COMMIT_CURSOR_FORMAT_VERSION ||
      tmqCursorGetU16(buf + 6) != TMQ_COMMIT_CURSOR_HEADER_LEN ||
      tmqCursorGetU32(buf + 8) != 0 ||
      tmqCursorGetU32(buf + 12) != TQ_OFFSET_VERSION) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  int32_t bodyLen = (int32_t)tmqCursorGetU32(buf + 16);
  if (bodyLen < 0 ||
      bodyLen != encodedLen - TMQ_COMMIT_CURSOR_FIXED_LEN) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  uint32_t expectedCrc = tmqCursorGetU32(buf + encodedLen - 4);
  uint32_t actualCrc = crc32c_sf(0, buf, (size_t)(encodedLen - 4));
  if (expectedCrc != actualCrc) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  int32_t offset = TMQ_COMMIT_CURSOR_HEADER_LEN;
  const int32_t end = encodedLen - TMQ_COMMIT_CURSOR_CRC_LEN;
  if (!tmqCursorHasRemaining(offset, end, 4)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  int32_t topicLen = (int32_t)tmqCursorGetU32(buf + offset);
  offset += 4;
  if (!tmqCursorHasRemaining(offset, end, topicLen)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  const uint8_t* topic = buf + offset;
  offset += topicLen;

  if (!tmqCursorHasRemaining(offset, end, 4)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  int32_t groupLen = (int32_t)tmqCursorGetU32(buf + offset);
  offset += 4;
  if (!tmqCursorHasRemaining(offset, end, groupLen)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  const uint8_t* group = buf + offset;
  offset += groupLen;

  if (!tmqCursorHasRemaining(offset, end, 8 + 4 + 4 + 4)) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }
  int64_t consumerId = tmqCursorGetI64(buf + offset);
  offset += 8;
  int32_t vgId = tmqCursorGetI32(buf + offset);
  offset += 4;
  int32_t epoch = tmqCursorGetI32(buf + offset);
  offset += 4;
  int32_t encodedOffsetLen = (int32_t)tmqCursorGetU32(buf + offset);
  offset += 4;
  if (encodedOffsetLen <= 0 ||
      !tmqCursorHasRemaining(offset, end, encodedOffsetLen) ||
      offset + encodedOffsetLen != end) {
    return TSDB_CODE_TMQ_COMMIT_CURSOR_INVALID;
  }

  SMqCommitCursor parsed = {0};
  int32_t code = tmqCursorCopyString(parsed.topic, sizeof(parsed.topic), topic,
                                    topicLen);
  if (code == TSDB_CODE_SUCCESS) {
    code = tmqCursorCopyString(parsed.group, sizeof(parsed.group), group,
                              groupLen);
  }
  if (code == TSDB_CODE_SUCCESS) {
    code = tmqCursorDecodeOffset(buf + offset, encodedOffsetLen,
                                &parsed.offset);
  }
  if (code != TSDB_CODE_SUCCESS) {
    tmqDestroyCommitCursor(&parsed);
    return code;
  }

  parsed.consumerId = consumerId;
  parsed.vgId = vgId;
  parsed.epoch = epoch;
  *cursor = parsed;
  return TSDB_CODE_SUCCESS;
}

void tmqDestroyCommitCursor(SMqCommitCursor* cursor) {
  if (cursor == NULL) {
    return;
  }
  tOffsetDestroy(&cursor->offset);
  (void)memset(cursor, 0, sizeof(*cursor));
}

int32_t tmq_get_commit_cursor(tmq_t* tmq, const TAOS_RES* msg, void** cursor,
                             int32_t* cursorLen) {
  if (cursor == NULL || cursorLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *cursor = NULL;
  *cursorLen = 0;
  if (tmq == NULL || msg == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (!(TD_RES_TMQ(msg) || TD_RES_TMQ_RAW(msg) || TD_RES_TMQ_META(msg) ||
        TD_RES_TMQ_METADATA(msg) || TD_RES_TMQ_BATCH_META(msg))) {
    return TSDB_CODE_TMQ_INVALID_MSG;
  }

  SMqRspObj* result = (SMqRspObj*)msg;
  char       group[TSDB_CGROUP_LEN] = {0};
  int64_t    consumerId = 0;
  int32_t    epoch = 0;
  tmqRlock(tmq);
  consumerId = tmq->consumerId;
  epoch = atomic_load_32(&tmq->epoch);
  tstrncpy(group, tmq->groupId, sizeof(group));
  if (result->head.consumerId != consumerId ||
      result->head.epoch != epoch) {
    tmqRUnlock(tmq);
    tqWarnC("consumer:0x%" PRIx64 " export commit cursor rejected, stale result epoch:%d current epoch:%d",
            consumerId, result->head.epoch, epoch);
    return TSDB_CODE_TMQ_COMMIT_CURSOR_STALE;
  }

  SMqClientVg* vg = NULL;
  int32_t code = getClientVg(tmq, result->topic, result->vgId, &vg);
  tmqRUnlock(tmq);
  if (code != TSDB_CODE_SUCCESS) {
    tqWarnC("consumer:0x%" PRIx64 " export commit cursor rejected, topic:%s vgId:%d not assigned, code:%s",
            consumerId, result->topic, result->vgId, tstrerror(code));
    return code;
  }

  SMqCommitCursor parsed = {0};
  parsed.consumerId = consumerId;
  parsed.vgId = result->vgId;
  parsed.epoch = epoch;
  tstrncpy(parsed.group, group, sizeof(parsed.group));
  tstrncpy(parsed.topic, result->topic, sizeof(parsed.topic));
  code = tOffsetCopyEx(&parsed.offset, &result->rspOffset);
  if (code != TSDB_CODE_SUCCESS) {
    tmqDestroyCommitCursor(&parsed);
    tqErrorC("consumer:0x%" PRIx64 " export commit cursor failed, topic:%s vgId:%d copy offset error, code:%s",
             consumerId, result->topic, result->vgId, tstrerror(code));
    return code;
  }

  uint8_t* encoded = NULL;
  int32_t  encodedLen = 0;
  code = tmqEncodeCommitCursor(&parsed, &encoded, &encodedLen);
  tmqDestroyCommitCursor(&parsed);
  if (code != TSDB_CODE_SUCCESS) {
    tqErrorC("consumer:0x%" PRIx64 " export commit cursor failed, topic:%s vgId:%d encode error, code:%s",
             consumerId, result->topic, result->vgId, tstrerror(code));
    return code;
  }

  tqDebugC("consumer:0x%" PRIx64 " export commit cursor succeeded, topic:%s vgId:%d epoch:%d offsetType:%d len:%d",
           consumerId, result->topic, result->vgId, epoch, result->rspOffset.type, encodedLen);
  *cursor = encoded;
  *cursorLen = encodedLen;
  return TSDB_CODE_SUCCESS;
}

void tmq_free_commit_cursor(void* cursor) {
  taosMemoryFree(cursor);
}
