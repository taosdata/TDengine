/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 */

#ifndef TDENGINE_CQ_SUBSCRIBE_RECOVERY_H_
#define TDENGINE_CQ_SUBSCRIBE_RECOVERY_H_

#include <stdint.h>

#define CQ_SUBSCRIBE_RECOVERY_MAGIC 0x43515352U
#define CQ_SUBSCRIBE_RECOVERY_VERSION 1U
#define CQ_SUBSCRIBE_RECOVERY_FILE TD_TMP_DIR_PATH "mnode_test_cq_subscribe_rpc/cq-subscribe-recovery.bin"

typedef struct {
  int32_t type;
  int32_t expectedCode;
  int32_t expectedStage;
  int64_t opId;
  uint32_t payloadLength;
} SCqSubscribeRecoveryRecord;

#endif
