/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 */

#ifndef _TD_LOCAL_MERGE_H_
#define _TD_LOCAL_MERGE_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "os.h"
#include "tmsg.h"

typedef enum {
  LOCAL_MERGE_ACTIVE = 0,
  LOCAL_MERGE_COMPLETE,
  LOCAL_MERGE_FAILED,
  LOCAL_MERGE_CANCELLED,
} ELocalMergeState;

typedef struct {
  SRWLatch         lock;
  SLocalMergeNodeKey key;
  ELocalMergeScope scope;
  int32_t          functionId;
  int32_t          reducerId;
  ELocalMergeState state;
  int32_t          errCode;
  SLocalMergeMemberIdentity errMember;
  bool             cancelRequested;
  bool             dropRequested;
  bool             retryFenced;
  int32_t          expectedMembers;
  int32_t          registeredMembers;
  int32_t          completedMembers;
  int32_t          refCount;
  uint64_t         membershipVersion;
  SHashObj*        pMembers;  // task-para member identity -> completion state
  void*            pReducerState;
  bool             reducerInitializing;
  bool             reducerInitSyncInitialized;
  TdThreadMutex    reducerInitMutex;
  TdThreadCond     reducerInitCond;
  FLocalMergeReducePut fpReducePut;
  FLocalMergeReduceEnd fpReduceEnd;
  FLocalMergeStateFree fpFreeState;
} SLocalMergeHeader;

int32_t qGetNodeLocalMergeState(const SLocalMergeNodeKey* pKey, int32_t expectedMembers,
                                uint64_t membershipVersion, SLocalMergeHeader** ppHeader);
int32_t qBuildLocalMergeMembershipVersion(const SArray* pProducerIds, uint64_t* pVersion);
int32_t qGetNodeLocalMergeStateByContract(const SLocalMergeRuntimeContract* pContract, int32_t reducerId,
                                          SLocalMergeHeader** ppHeader);
int32_t qRegisterLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity);
int32_t qCompleteLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity);
int32_t qFailLocalMerge(SLocalMergeHeader* pHeader, int32_t code);
int32_t qFailLocalMergeMember(SLocalMergeHeader* pHeader, const SLocalMergeMemberIdentity* pIdentity, int32_t code);
int32_t qCancelLocalMerge(SLocalMergeHeader* pHeader);
void    qReleaseLocalMergeState(SLocalMergeHeader* pHeader);

#ifdef __cplusplus
}
#endif

#endif
