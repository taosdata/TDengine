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

#define _DEFAULT_SOURCE
#include "dmMgmt.h"
#include "dmUtil.h"
#include "monitor.h"
#include "audit.h"
#include "vnode.h"

int32_t dmOpenNode(SMgmtWrapper *pWrapper) {
  int32_t code = 0;
  SDnode *pDnode = pWrapper->pDnode;

  if (taosMkDir(pWrapper->path) != 0) {
    code = terrno;
    dError("node:%s, failed to create dir:%s since %s", pWrapper->name, pWrapper->path, tstrerror(code));
    return code;
  }

  SMgmtOutputOpt output = {0};
  SMgmtInputOpt  input = dmBuildMgmtInputOpt(pWrapper);

  dInfo("node:%s, start to open", pWrapper->name);
  tmsgSetDefault(&input.msgCb);
  if ((code = (*pWrapper->func.openFp)(&input, &output)) != 0) {
    dError("node:%s, failed to open since %s", pWrapper->name, tstrerror(code));
    return code;
  }
  dInfo("node:%s, has been opened", pWrapper->name);

  // Publish the management handle before flagging the wrapper as deployed.
  // dmProcessRpcMsg() dispatches a message as soon as dmMarkWrapper() observes
  // `deployed`, and the node handlers dereference pWrapper->pMgmt without checking
  // it. If `deployed` became visible first, a sync message (e.g. an mnode heartbeat
  // or snapshot response arriving while `create mnode` is still opening the node)
  // would dereference a NULL pMgmt and crash taosd. Writing both fields under the
  // wrapper lock makes the reader's rdlock in dmMarkWrapper() order them.
  (void)taosThreadRwlockWrlock(&pWrapper->lock);
  if (output.pMgmt != NULL) {
    pWrapper->pMgmt = output.pMgmt;
  }
  pWrapper->deployed = true;
  (void)taosThreadRwlockUnlock(&pWrapper->lock);

  dmReportStartup(pWrapper->name, "opened");
  return 0;
}

int32_t dmStartNode(SMgmtWrapper *pWrapper) {
  int32_t code = 0;
  if (pWrapper->func.startFp != NULL) {
    dDebug("node:%s, start to start", pWrapper->name);
    if ((code = (*pWrapper->func.startFp)(pWrapper->pMgmt)) != 0) {
      dError("node:%s, failed to start since %s", pWrapper->name, tstrerror(code));
      // dmOpenNode() published pMgmt and marked the wrapper deployed before this call.
      // startFp must not free the management handle (the wrapper owns it), so a failure
      // here would otherwise leave the wrapper dispatchable with a half-started node,
      // or with a dangling pMgmt if startFp tore itself down. Roll back the same way
      // dmRunDnode() does when dmStartNodes() fails: stop and close the node so
      // `deployed` is cleared and pMgmt is released exactly once via closeFp.
      dmStopNode(pWrapper);
      dmCloseNode(pWrapper);
      return code;
    }
    dDebug("node:%s, has been started", pWrapper->name);
  }

  dmReportStartup(pWrapper->name, "started");
  return 0;
}

void dmStopNode(SMgmtWrapper *pWrapper) {
  if (pWrapper->func.stopFp != NULL && pWrapper->pMgmt != NULL) {
    dDebug("node:%s, start to stop", pWrapper->name);
    (*pWrapper->func.stopFp)(pWrapper->pMgmt);
    dDebug("node:%s, has been stopped", pWrapper->name);
  }
}

void dmCloseNode(SMgmtWrapper *pWrapper) {
  dInfo("node:%s, start to close", pWrapper->name);
  pWrapper->deployed = false;

  while (pWrapper->refCount > 0) {
    taosMsleep(10);
  }

  (void)taosThreadRwlockWrlock(&pWrapper->lock);
  if (pWrapper->pMgmt != NULL) {
    (*pWrapper->func.closeFp)(pWrapper->pMgmt);
    pWrapper->pMgmt = NULL;
  }
  (void)taosThreadRwlockUnlock(&pWrapper->lock);

  dInfo("node:%s, has been closed", pWrapper->name);
}

static int32_t dmOpenNodes(SDnode *pDnode) {
  int32_t code = 0;
  for (EDndNodeType ntype = DNODE; ntype < NODE_END; ++ntype) {
    SMgmtWrapper *pWrapper = &pDnode->wrappers[ntype];
    if (!pWrapper->required) continue;
    if ((code = dmOpenNode(pWrapper)) != 0) {
      dError("node:%s, failed to open since %s", pWrapper->name, tstrerror(code));
      return code;
    }
  }

  auditSetDnodeId(dmGetDnodeId(&pDnode->data));
  monSetDnodeId(dmGetDnodeId(&pDnode->data));
  vnodeSetDnodeId(dmGetDnodeId(&pDnode->data));

  dmSetStatus(pDnode, DND_STAT_RUNNING);
  return 0;
}

static int32_t dmStartNodes(SDnode *pDnode) {
  int32_t code = 0;
  for (EDndNodeType ntype = DNODE; ntype < NODE_END; ++ntype) {
    SMgmtWrapper *pWrapper = &pDnode->wrappers[ntype];
    if (!pWrapper->required) continue;
    if ((code = dmStartNode(pWrapper)) != 0) {
      dError("node:%s, failed to start since %s", pWrapper->name, tstrerror(code));
      return code;
    }
  }

  dInfo("The daemon initialized successfully");
  dmReportStartup("The daemon", "initialized successfully");
  return 0;
}

static void dmStopNodes(SDnode *pDnode) {
  for (EDndNodeType n = DNODE; n < NODE_END; ++n) {
    SMgmtWrapper *pWrapper = &pDnode->wrappers[n];
    dmStopNode(pWrapper);
  }
}

static void dmCloseNodes(SDnode *pDnode) {
  for (EDndNodeType n = DNODE; n < NODE_END; ++n) {
    SMgmtWrapper *pWrapper = &pDnode->wrappers[n];
    dmCloseNode(pWrapper);
  }
}

int32_t dmRunDnode(SDnode *pDnode) {
  int32_t code = 0;
  int32_t count = 0;

  tsDndStartOsUptime = taosGetOsUptime();

  // Sync the encryption keys with the cluster before any module is opened with them.
  if ((code = dmStartupKeySync(pDnode)) != 0) {
    dError("failed to sync encryption keys at startup since %s", tstrerror(code));
    return code;
  }

  if ((code = dmOpenNodes(pDnode)) != 0) {
    dError("failed to open nodes since %s", tstrerror(code));
    dmCloseNodes(pDnode);
    return code;
  }

  if (dmRepairFlowEnabled()) {
    dInfo("repair flow finished, the process will exit without entering service mode");
    dmSetStatus(pDnode, DND_STAT_STOPPED);
    dmStopNodes(pDnode);
    dmCloseNodes(pDnode);
    return 0;
  }

  if ((code = dmStartNodes(pDnode)) != 0) {
    dError("failed to start nodes since %s", tstrerror(code));
    dmSetStatus(pDnode, DND_STAT_STOPPED);
    dmStopNodes(pDnode);
    dmCloseNodes(pDnode);
    return code;
  }
  tsDndStart = taosGetTimestampMs();  // also used to wait for dnode to start
  if (tsDndStart == 0) ++tsDndStart;  // avoid 0

  while (1) {
    if (pDnode->stop) {
      dInfo("The daemon is about to stop");
      dmSetStatus(pDnode, DND_STAT_STOPPED);
      dmStopNodes(pDnode);
      dmCloseNodes(pDnode);
      return 0;
    }

    if (count == 10) {
      if(osUpdate() != 0) {
        dError("failed to update os info");
      }
      count = 0;
    } else {
      count++;
    }

    taosMsleep(100);
  }
}
