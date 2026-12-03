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

#ifndef _TD_MND_CONSUMER_H_
#define _TD_MND_CONSUMER_H_

#include "mndInt.h"

#ifdef __cplusplus
extern "C" {
#endif

enum {
  MQ_CONSUMER_STATUS_REBALANCE = 1,
  MQ_CONSUMER_STATUS_READY,
  //  MQ_CONSUMER_STATUS_LOST,
};

int32_t mndInitConsumer(SMnode *pMnode);
void    mndCleanupConsumer(SMnode *pMnode);
int32_t mndSendConsumerMsg(SMnode *pMnode, int64_t consumerId, uint16_t msgType, SRpcHandleInfo *info);

int32_t mndAcquireConsumer(SMnode *pMnode, int64_t consumerId, SMqConsumerObj **pConsumer);
void    mndReleaseConsumer(SMnode *pMnode, SMqConsumerObj *pConsumer);

SSdbRaw *mndConsumerActionEncode(SMqConsumerObj *pConsumer);
SSdbRow *mndConsumerActionDecode(SSdbRaw *pRaw);

int32_t mndSetConsumerCommitLogs(STrans *pTrans, SMqConsumerObj *pConsumer);
int32_t mndSetConsumerDropLogs(STrans *pTrans, SMqConsumerObj *pConsumer);

const char *mndConsumerStatusName(int status);

bool mndConsumerIsOffLine(int32_t hbStatus, int32_t pollStatus, const SMqConsumerObj *pConsumer);

#define MND_TMQ_NULL_CHECK(c)                          \
  do {                                                 \
    if (c == NULL) {                                   \
      code = TAOS_GET_TERRNO(TSDB_CODE_OUT_OF_MEMORY); \
      lino = __LINE__;                                 \
      goto END;                                        \
    }                                                  \
  } while (0)

#define MND_TMQ_RETURN_CHECK(c) \
  do {                          \
    code = c;                   \
    if (code != 0) {            \
      lino = __LINE__;          \
      goto END;                 \
    }                           \
  } while (0)

#define MND_TMQ_CONDITION_CHECK(c,ret) \
  do {                          \
    if (!(c)) {                 \
      code = ret;               \
      lino = __LINE__;          \
      goto END;                 \
    }                           \
  } while (0)

#define PRINT_LOG_END                                               \
  if (code != 0) {                                                        \
    mError("%s failed at line:%d since:%s", __func__, lino, tstrerror(code)); \
  } else {                                                                \
    mDebug("%s return success", __func__);                                \
  }

#define PRINT_LOG_START mDebug("%s start", __func__);

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_CONSUMER_H_*/
