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

#define ALLOW_FORBID_FUNC
#define _DEFAULT_SOURCE
#include "os.h"
#ifdef WINDOWS
#include "wincrypt.h"
#include "windows.h"
#else
#ifndef TD_ASTRA
#include <sys/file.h>
#endif // !TD_ASTRA
#include <unistd.h>
#endif

void taosSeedRand(uint32_t seed) { return srand(seed); }

uint32_t taosRand(void) { return rand(); }

uint32_t taosRandR(uint32_t* pSeed) {
#ifdef WINDOWS
  return rand_s(pSeed);
#else
  return rand_r(pSeed);
#endif
}

// Thread-local, lock-free RNG for per-write hot paths (see osRand.h for the rationale). Each thread
// lazily seeds its own state from taosSafeRand() on first use, then advances it via taosRandR() --
// no shared/global state, so no cross-thread lock contention regardless of how many threads call in.
uint32_t taosRandTL(void) {
  static threadlocal bool     tsRandTLInited = false;
  static threadlocal uint32_t tsRandTLSeed = 0;
  if (!tsRandTLInited) {
    tsRandTLSeed = taosSafeRand() ^ (uint32_t)taosGetSelfPthreadId();
    if (tsRandTLSeed == 0) tsRandTLSeed = 1;  // rand_r() degenerates on a zero seed
    tsRandTLInited = true;
  }
  return taosRandR(&tsRandTLSeed);
}

uint32_t taosSafeRand(void) {
#ifdef WINDOWS
  uint32_t   seed = taosRand();
  HCRYPTPROV hCryptProv;
  if (!CryptAcquireContext(&hCryptProv, NULL, NULL, PROV_RSA_FULL, 0)) {
    if (!CryptAcquireContext(&hCryptProv, NULL, NULL, PROV_RSA_FULL, CRYPT_NEWKEYSET)) {
      return seed;
    }
  }
  if (hCryptProv != NULL) {
    if (!CryptGenRandom(hCryptProv, 4, &seed)) return seed;
  }
  if (hCryptProv != NULL) CryptReleaseContext(hCryptProv, 0);
  return seed;
#elif defined(TD_ASTRA)
  return (uint32_t)taosGetTimestampSec();
#else
  TdFilePtr pFile;
  int       seed;

  pFile = taosOpenFile("/dev/urandom", TD_FILE_READ);
  if (pFile == NULL) {
    seed = (int)taosGetTimestampSec();
  } else {
    int64_t len = taosReadFile(pFile, &seed, sizeof(seed));
    if (len < 0) {
      seed = (int)taosGetTimestampSec();
    }
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  }

  return (uint32_t)seed;
#endif
}

bool taosSecureRandBytes(uint8_t* pBuf, int32_t size) {
  if (!pBuf || size <= 0) return false;
#ifdef WINDOWS
  HCRYPTPROV provider;
  if (!CryptAcquireContext(&provider, NULL, NULL, PROV_RSA_FULL, CRYPT_VERIFYCONTEXT)) return false;
  bool ok = CryptGenRandom(provider, size, pBuf) != 0;
  CryptReleaseContext(provider, 0);
  return ok;
#else
  TdFilePtr file = taosOpenFile("/dev/urandom", TD_FILE_READ);
  if (!file) return false;
  bool ok = taosReadFile(file, pBuf, size) == size;
  TAOS_SKIP_ERROR(taosCloseFile(&file));
  return ok;
#endif
}

void taosSafeRandBytes(uint8_t* pBuf, int32_t size) {
#ifndef TD_ASTRA
  if (taosSecureRandBytes(pBuf, size)) return;
#endif
  for (int32_t i = 0; i < size; ++i) {
    pBuf[i] = (uint8_t)(taosRand() % 256);
  }
}

void taosRandStr(char* str, int32_t size) {
  const char* set = "abcdefghijklmnopqrstuvwxyz0123456789-_.";
  int32_t     len = 39;

  for (int32_t i = 0; i < size; ++i) {
    str[i] = set[taosRand() % len];
  }
}

void taosRandStr2(char* str, int32_t size) {
  const char* set = "abcdefghijklmnopqrstuvwxyz0123456789@";
  int32_t     len = 37;

  for (int32_t i = 0; i < size; ++i) {
    str[i] = set[taosRand() % len];
  }
}