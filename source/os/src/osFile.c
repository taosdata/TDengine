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
#include "os.h"
#include "osSemaphore.h"
#include "osInt.h"
#include "tdef.h"
#include "zlib.h"

#ifdef WINDOWS
#include <WinBase.h>
#include <aclapi.h>
#include <authz.h>
#include <io.h>
#include <ktmw32.h>
#include <winioctl.h>
#include <winternl.h>
#define F_OK 0
#define X_OK 1
#define W_OK 2
#define R_OK 4

#define _SEND_FILE_STEP_ 1024

#else
#include <fcntl.h>
#ifndef TD_ASTRA
#include <sys/file.h>

#if !defined(_TD_DARWIN_64)
#include <sys/sendfile.h>
#endif
#endif
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>
#define LINUX_FILE_NO_TEXT_OPTION 0
#define O_TEXT                    LINUX_FILE_NO_TEXT_OPTION

#define _SEND_FILE_STEP_ 1000
#endif

typedef int32_t FileFd;

#ifdef WINDOWS
typedef struct TdFile {
  TdThreadRwlock rwlock;
  HANDLE         hFile;
  FILE          *fp;
  int32_t        tdFileOptions;
} TdFile;
#else
typedef struct TdFile {
  TdThreadRwlock rwlock;
  FileFd         fd;
  FILE          *fp;
} TdFile;
#endif  // WINDOWS

#define FILE_WITH_LOCK 1

#ifdef BUILD_WITH_RAND_ERR
#define STUB_RAND_IO_ERR(ret)                                \
  if (tsEnableRandErr && (tsRandErrScope & RAND_ERR_FILE)) { \
    uint32_t r = taosRand() % tsRandErrDivisor;              \
    if ((r + 1) <= tsRandErrChance) {                        \
      errno = EIO;                                           \
      terrno = TAOS_SYSTEM_ERROR(errno);                     \
      return (ret);                                          \
    }                                                        \
  }
#else
#define STUB_RAND_IO_ERR(ret)
#endif

void taosGetTmpfilePath(const char *inputTmpDir, const char *fileNamePrefix, char *dstPath) {
  if (inputTmpDir == NULL || fileNamePrefix == NULL) return;

  // A process-global atomic sequence guarantees a unique temp file name across
  // all threads on every platform (WIN, Linux, MAC OS).
  static uint64_t seqId = 0;

  char    tmpPath[PATH_MAX];
  int32_t len = (int32_t)strlen(inputTmpDir);
  (void)memcpy(tmpPath, inputTmpDir, len);

#ifdef WINDOWS
  if (tmpPath[len - 1] != '/' && tmpPath[len - 1] != '\\') {
    tmpPath[len++] = '\\';
  }
#else
  if (tmpPath[len - 1] != '/') {
    tmpPath[len++] = '/';
  }
#endif

  snprintf(tmpPath + len, sizeof(tmpPath) - len, "%s%s%s", TD_TMP_FILE_PREFIX,
           fileNamePrefix, "-%d-%s");

  char seq[32] = {0};
  (void)snprintf(seq, sizeof(seq), "%" PRIu64, atomic_add_fetch_64(&seqId, 1));
  (void)snprintf(dstPath, PATH_MAX, tmpPath, taosGetPId(), seq);
}

int64_t taosCopyFile(const char *from, const char *to) {
  if (from == NULL || to == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
#ifdef WINDOWS
  if (CopyFile(from, to, 0)) {
    return 1;
  } else {
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return -1;
  }
#else
  char    buffer[4096];
  int64_t size = 0;
  int64_t bytes;
  int32_t code = TSDB_CODE_SUCCESS;

  TdFilePtr pFileFrom = NULL;
  TdFilePtr pFileTo = NULL;
  pFileFrom = taosOpenFile(from, TD_FILE_READ);
  if (pFileFrom == NULL) {
    code = terrno;
    goto _err;
  }

  pFileTo = taosOpenFile(to, TD_FILE_CREATE | TD_FILE_WRITE | TD_FILE_EXCL);
  if (pFileTo == NULL) {
    code = terrno;
    goto _err;
  }

  while (true) {
    bytes = taosReadFile(pFileFrom, buffer, sizeof(buffer));
    if (bytes < 0) {
      code = terrno;
      goto _err;
    }

    if (bytes == 0) break;

    size += bytes;

    if (taosWriteFile(pFileTo, (void *)buffer, bytes) < bytes) {
      code = terrno;
      goto _err;
    }
    if (bytes < sizeof(buffer)) break;
  }

  code = taosFsyncFile(pFileTo);
  if (code != 0) {
    goto _err;
  }

  TAOS_UNUSED(taosCloseFile(&pFileFrom));
  TAOS_UNUSED(taosCloseFile(&pFileTo));

  if (code != 0) {
    terrno = code;
    return -1;
  }

  return size;

_err:

  if (pFileFrom != NULL) TAOS_SKIP_ERROR(taosCloseFile(&pFileFrom));
  if (pFileTo != NULL) TAOS_SKIP_ERROR(taosCloseFile(&pFileTo));
  /* coverity[+retval] */
  TAOS_SKIP_ERROR(taosRemoveFile(to));

  terrno = code;
  return -1;
#endif
}

TdFilePtr taosCreateFile(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  TdFilePtr fp = taosOpenFile(path, tdFileOptions);
  if (!fp) {
    if (errorIsFileNotExist(terrno)) {
      // Try to create directory recursively
      char s[PATH_MAX];
      tstrncpy(s, path, sizeof(s));
      if (taosMulMkDir(taosDirName(s)) != 0) {
        return NULL;
      }
      fp = taosOpenFile(path, tdFileOptions);
      if (!fp) {
        return NULL;
      }
    }
  }

  return fp;
}

int32_t taosRemoveFile(const char *path) {
  OS_PARAM_CHECK(path);
  int32_t code = remove(path);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return code;
}

int32_t taosRenameFileEx(const char *oldName, const char *newName, bool allowFallback) {
  OS_PARAM_CHECK(oldName);
  OS_PARAM_CHECK(newName);
#ifdef WINDOWS
  bool finished = false;

  HANDLE transactionHandle = CreateTransaction(NULL, NULL, 0, 0, 0, INFINITE, NULL);
  if (transactionHandle == INVALID_HANDLE_VALUE) {
    DWORD error = GetLastError();
    ERRNO = error;
    terrno = TAOS_SYSTEM_WINAPI_ERROR(error);
    return terrno;
  }

  BOOL result = MoveFileTransacted(oldName, newName, NULL, NULL, MOVEFILE_REPLACE_EXISTING, transactionHandle);

  if (result) {
    finished = CommitTransaction(transactionHandle);
    if (!finished) {
      DWORD error = GetLastError();
      ERRNO = error;
      terrno = TAOS_SYSTEM_WINAPI_ERROR(error);
    }
  } else {
    RollbackTransaction(transactionHandle);
    DWORD error = GetLastError();
    // A transacted rename conflicts with a handle opened outside the transaction, e.g. the log file that
    // is rotated while still open. Only when the caller allows it, and only for that conflict, retry
    // without the transaction; every other failure is reported as it is.
    if (allowFallback && error == ERROR_TRANSACTIONAL_CONFLICT) {
      if (MoveFileEx(oldName, newName, MOVEFILE_REPLACE_EXISTING)) {
        CloseHandle(transactionHandle);
        return TSDB_CODE_SUCCESS;
      }
      // Report why the retry failed, not the conflict that led to it.
      error = GetLastError();
    }
    ERRNO = error;
    terrno = TAOS_SYSTEM_WINAPI_ERROR(error);
    finished = false;
  }

  CloseHandle(transactionHandle);

  return finished ? 0 : terrno;
#else
#ifdef TD_ASTRA // TD_ASTRA_TODO
  if (taosCheckExistFile(newName)) taosRemoveFile(newName);
#endif
  int32_t code = rename(oldName, newName);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
#endif
}

int32_t taosRenameDir(const char *oldName, const char *newName) {
#ifdef WINDOWS
  OS_PARAM_CHECK(oldName);
  OS_PARAM_CHECK(newName);
  if (!MoveFileExA(oldName, newName, 0)) return (terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError()));
  return 0;
#else
  return taosRenameFile(oldName, newName);
#endif
}

int32_t taosRenameFile(const char *oldName, const char *newName) {
  return taosRenameFileEx(oldName, newName, false);
}

int32_t taosStatFile(const char *path, int64_t *size, int64_t *mtime, int64_t *atime) {
  OS_PARAM_CHECK(path);
#ifdef WINDOWS
  struct _stati64 fileStat = {0};
  int32_t         code = _stati64(path, &fileStat);
#else
  struct stat fileStat = {0};
  int32_t     code = stat(path, &fileStat);
#endif
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  if (size != NULL) {
    *size = fileStat.st_size;
  }

  if (mtime != NULL) {
    *mtime = fileStat.st_mtime;
  }

  if (atime != NULL) {
    *atime = fileStat.st_atime;
  }

  return 0;
}

static int32_t taosFinishFileMode(int32_t code, int32_t fileMode, int32_t *mode) {
  if (code == -1) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  *mode = fileMode;
  return 0;
}

int32_t taosGetFileMode(const char *path, int32_t *mode) {
  OS_PARAM_CHECK(path);
  OS_PARAM_CHECK(mode);
#ifdef WINDOWS
  struct _stati64 fileStat = {0};
  int32_t         code = _stati64(path, &fileStat);
#else
  struct stat fileStat = {0};
  int32_t     code = stat(path, &fileStat);
#endif
#ifdef WINDOWS
  return taosFinishFileMode(code,
                            (int32_t)(fileStat.st_mode & (_S_IREAD | _S_IWRITE | _S_IEXEC)), mode);
#else
  return taosFinishFileMode(code, (int32_t)(fileStat.st_mode & (S_IRWXU | S_IRWXG | S_IRWXO)), mode);
#endif
}

int32_t taosGetFileDiskID(const char *path, int64_t *diskid) {
  OS_PARAM_CHECK(path);
#ifdef WINDOWS
  struct _stati64 fileStat;
  int32_t         code = _stati64(path, &fileStat);
#else
  struct stat fileStat;
  int32_t     code = stat(path, &fileStat);
#endif
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  if (diskid != NULL) {
    *diskid = fileStat.st_dev;
  }

  return 0;
}

int32_t taosDevInoFile(TdFilePtr pFile, int64_t *stDev, int64_t *stIno) {
#ifdef WINDOWS
  if (pFile == NULL || pFile->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  BY_HANDLE_FILE_INFORMATION bhfi;
  if (GetFileInformationByHandle(pFile->hFile, &bhfi) == FALSE) {
    DWORD error = GetLastError();
    terrno = TAOS_SYSTEM_WINAPI_ERROR(error);
    return terrno;
  }

  if (stDev != NULL) {
    *stDev = (int64_t)(bhfi.dwVolumeSerialNumber);
  }

  if (stIno != NULL) {
    *stIno = (int64_t)((((uint64_t)bhfi.nFileIndexHigh) << 32) + bhfi.nFileIndexLow);
  }

#else
  if (pFile == NULL || pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  struct stat fileStat;
  int32_t     code = fstat(pFile->fd, &fileStat);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  if (stDev != NULL) {
    *stDev = fileStat.st_dev;
  }

  if (stIno != NULL) {
    *stIno = fileStat.st_ino;
  }
#endif

  return 0;
}

static bool taosFileRejectsStreamOptions(int32_t tdFileOptions, bool streamRequested) {
  return streamRequested && (tdFileOptions & (TD_FILE_PRIVATE | TD_FILE_EXCL)) != 0;
}

static bool taosFileRejectsPrivateWithoutCreate(int32_t tdFileOptions) {
  return (tdFileOptions & TD_FILE_PRIVATE) != 0 && (tdFileOptions & TD_FILE_CREATE) == 0;
}

FILE *taosOpenFileForStream(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  /* fopen-style streams cannot request an owner-only creation mode. Keep this
   * as an invalid option combination, matching TD_FILE_PRIVATE|TD_FILE_STREAM
   * validation in taosOpenFile. */
  if (taosFileRejectsStreamOptions(tdFileOptions, true)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  char *mode = NULL;
  if (tdFileOptions & TD_FILE_APPEND) {
    mode = (tdFileOptions & TD_FILE_TEXT) ? "at+" : "ab+";
  } else if (tdFileOptions & TD_FILE_TRUNC) {
    mode = (tdFileOptions & TD_FILE_TEXT) ? "wt+" : "wb+";
  } else if ((tdFileOptions & TD_FILE_READ) && !(tdFileOptions & TD_FILE_WRITE)) {
    mode = (tdFileOptions & TD_FILE_TEXT) ? "rt" : "rb";
  } else {
    mode = (tdFileOptions & TD_FILE_TEXT) ? "rt+" : "rb+";
  }
  FILE *f = fopen(path, mode);
  if (NULL == f) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return f;
}

#ifdef WINDOWS
HANDLE taosOpenFileNotStream(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return INVALID_HANDLE_VALUE;
  }
  if (tdFileOptions & TD_FILE_PRIVATE) {
    terrno = TSDB_CODE_NOT_SUPPORTED_IN_WINDOWS;
    return INVALID_HANDLE_VALUE;
  }
  DWORD openMode = 0;
  DWORD access = 0;
  DWORD fileFlag = FILE_ATTRIBUTE_NORMAL;
  DWORD shareMode = FILE_SHARE_READ;

  openMode = OPEN_EXISTING;
  if (tdFileOptions & TD_FILE_EXCL) {
    openMode = CREATE_NEW;  // fail if exists; equivalent to O_CREAT|O_EXCL
  } else if ((tdFileOptions & TD_FILE_CREATE) && (tdFileOptions & TD_FILE_TRUNC)) {
    openMode = CREATE_ALWAYS;  // create or truncate existing; equivalent to O_CREAT|O_TRUNC
    access |= GENERIC_WRITE;
  } else if (tdFileOptions & TD_FILE_CREATE) {
    openMode = OPEN_ALWAYS;  // create if not exists, open if exists; equivalent to O_CREAT
  } else if (tdFileOptions & TD_FILE_TRUNC) {
    openMode = TRUNCATE_EXISTING;  // truncate existing; equivalent to O_TRUNC
    access |= GENERIC_WRITE;
  }
  if (tdFileOptions & TD_FILE_APPEND) {
    access |= FILE_APPEND_DATA;
  }
  if (tdFileOptions & TD_FILE_WRITE) {
    access |= GENERIC_WRITE;
  }

  shareMode |= FILE_SHARE_WRITE;
  if (tdFileOptions & TD_FILE_SHARE_DELETE) {
    shareMode |= FILE_SHARE_DELETE;
  }

  access |= GENERIC_READ;

  if (tdFileOptions & TD_FILE_AUTO_DEL) {
    fileFlag |= FILE_ATTRIBUTE_TEMPORARY;
  }
  if (tdFileOptions & TD_FILE_WRITE_THROUGH) {
    fileFlag |= FILE_FLAG_WRITE_THROUGH;
  }

  HANDLE h = CreateFile(path, access, shareMode, NULL, openMode, fileFlag, NULL);
  if (h != INVALID_HANDLE_VALUE && (tdFileOptions & TD_FILE_APPEND) && (tdFileOptions & TD_FILE_WRITE)) {
    SetFilePointer(h, 0, NULL, FILE_END);
  }
  if (h == INVALID_HANDLE_VALUE) {
    DWORD dwError = GetLastError();
    terrno = TAOS_SYSTEM_WINAPI_ERROR(dwError);
    // LPVOID lpMsgBuf;
    // FormatMessage(FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM, NULL, dwError, 0, (LPTSTR)&lpMsgBuf,
    // 0,
    //               NULL);
    // printf("CreateFile failed with error %d: %s", dwError, (char *)lpMsgBuf);
    // LocalFree(lpMsgBuf);
  }
  return h;
}

int64_t taosReadFile(TdFilePtr pFile, void *buf, int64_t count) {
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockRdlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif
  if (pFile->hFile == NULL) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  int64_t res = 0;
  DWORD   bytesRead;
  if (!ReadFile(pFile->hFile, buf, count, &bytesRead, NULL)) {
    DWORD errCode = GetLastError();
    terrno = TAOS_SYSTEM_WINAPI_ERROR(errCode);
    res = -1;
  } else {
    res = bytesRead;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  return res;
}

int64_t taosWriteFile(TdFilePtr pFile, const void *buf, int64_t count) {
  if (pFile == NULL || pFile->hFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockWrlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif

  DWORD bytesWritten;
  if (!WriteFile(pFile->hFile, buf, count, &bytesWritten, NULL)) {
    SET_ERRNO(GetLastError());
    terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
    bytesWritten = -1;
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  return bytesWritten;
}

int64_t taosPWriteFile(TdFilePtr pFile, const void *buf, int64_t count, int64_t offset) {
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockWrlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif
  if (pFile->hFile == NULL) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    return 0;
  }

  DWORD      ret = 0;
  OVERLAPPED ol = {0};
  ol.OffsetHigh = (uint32_t)((offset & 0xFFFFFFFF00000000LL) >> 0x20);
  ol.Offset = (uint32_t)(offset & 0xFFFFFFFFLL);

  SetLastError(0);
  BOOL result = WriteFile(pFile->hFile, buf, count, &ret, &ol);
  if (!result) {
    SET_ERRNO(GetLastError());
    terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
    ret = -1;
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  return ret;
}

int64_t taosLSeekFile(TdFilePtr pFile, int64_t offset, int32_t whence) {
  if (pFile == NULL || pFile->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockRdlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif

  LARGE_INTEGER liOffset;
  liOffset.QuadPart = offset;
  if (!SetFilePointerEx(pFile->hFile, liOffset, NULL, whence)) {
    SET_ERRNO(GetLastError());
    terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
    return -1;
  }

  liOffset.QuadPart = 0;
  if (!SetFilePointerEx(pFile->hFile, liOffset, &liOffset, FILE_CURRENT)) {
    SET_ERRNO(GetLastError());
    terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
    return -1;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  return liOffset.QuadPart;
}

int32_t taosFStatFile(TdFilePtr pFile, int64_t *size, int64_t *mtime) {
  if (pFile == NULL || pFile->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  if (size != NULL) {
    LARGE_INTEGER fileSize;
    if (!GetFileSizeEx(pFile->hFile, &fileSize)) {
      SET_ERRNO(GetLastError());
      terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
      return terrno;  // Error getting file size
    }
    *size = fileSize.QuadPart;
  }

  if (mtime != NULL) {
    FILETIME creationTime, lastAccessTime, lastWriteTime;
    if (!GetFileTime(pFile->hFile, &creationTime, &lastAccessTime, &lastWriteTime)) {
      SET_ERRNO(GetLastError());
      terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
      return terrno;  // Error getting file time
    }
    // Convert the FILETIME structure to a time_t value
    ULARGE_INTEGER ull;
    ull.LowPart = lastWriteTime.dwLowDateTime;
    ull.HighPart = lastWriteTime.dwHighDateTime;
    *mtime = (int64_t)((ull.QuadPart - 116444736000000000ULL) / 10000000ULL);
  }
  return 0;
}

int32_t taosLockFile(TdFilePtr pFile) {
  if (pFile == NULL || pFile->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  BOOL          fSuccess = FALSE;
  LARGE_INTEGER fileSize;
  OVERLAPPED    overlapped = {0};

  fSuccess = LockFileEx(pFile->hFile, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                        0,           // reserved
                        ~0,          // number of bytes to lock low
                        ~0,          // number of bytes to lock high
                        &overlapped  // overlapped structure
  );
  if (!fSuccess) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  return 0;
}

/* Lock a single byte far beyond the end of the file.  Windows byte-range locks
 * are mandatory, so locking the whole file (as taosLockFile does) makes the
 * live log unreadable for everybody else; the log writer only needs a mutual
 * exclusion token, and a token outside the data range keeps the file readable. */
int32_t taosLockFileAt(TdFilePtr pFile, int64_t offset, int64_t length) {
  if (pFile == NULL || pFile->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  OVERLAPPED    overlapped = {0};
  ULARGE_INTEGER pos;
  pos.QuadPart = (ULONGLONG)offset;
  overlapped.Offset = pos.LowPart;
  overlapped.OffsetHigh = pos.HighPart;

  if (!LockFileEx(pFile->hFile, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0,
                  (DWORD)length, 0, &overlapped)) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  return 0;
}

int32_t taosUnLockFileAt(TdFilePtr pFile, int64_t offset, int64_t length) {
  if (pFile == NULL || pFile->hFile == NULL) {
    return 0;
  }

  OVERLAPPED    overlapped = {0};
  ULARGE_INTEGER pos;
  pos.QuadPart = (ULONGLONG)offset;
  overlapped.Offset = pos.LowPart;
  overlapped.OffsetHigh = pos.HighPart;

  if (!UnlockFileEx(pFile->hFile, 0, (DWORD)length, 0, &overlapped)) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  return 0;
}

int32_t taosUnLockFile(TdFilePtr pFile) {
  if (pFile == NULL || pFile->hFile == NULL) {
    return 0;
  }
  BOOL       fSuccess = FALSE;
  OVERLAPPED overlapped = {0};

  fSuccess = UnlockFileEx(pFile->hFile, 0, ~0, ~0, &overlapped);
  if (!fSuccess) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  return 0;
}

int32_t taosFtruncateFile(TdFilePtr pFile, int64_t l_size) {
  if (pFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  if (pFile->hFile == NULL) {
    printf("Ftruncate file error, hFile was null\n");
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  LARGE_INTEGER li_0;
  li_0.QuadPart = (int64_t)0;
  BOOL cur = SetFilePointerEx(pFile->hFile, li_0, NULL, FILE_CURRENT);
  if (!cur) {
    printf("SetFilePointerEx Error getting current position in file.\n");
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return terrno;
  }

  LARGE_INTEGER li_size;
  li_size.QuadPart = l_size;
  BOOL cur2 = SetFilePointerEx(pFile->hFile, li_size, NULL, FILE_BEGIN);
  if (cur2 == 0) {
    int error = GetLastError();
    switch (error) {
      case ERROR_INVALID_HANDLE:
        SET_ERRNO(EBADF);
        break;
      default:
        SET_ERRNO(EIO);
        break;
    }
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  if (!SetEndOfFile(pFile->hFile)) {
    int error = GetLastError();
    printf("SetEndOfFile GetLastError is:%d", error);
    switch (error) {
      case ERROR_INVALID_HANDLE:
        SET_ERRNO(EBADF);
        break;
      default:
        SET_ERRNO(EIO);
        break;
    }
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
}

int64_t taosFSendFile(TdFilePtr pFileOut, TdFilePtr pFileIn, int64_t *offset, int64_t size) {
  if (pFileOut == NULL || pFileIn == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  if (pFileIn->hFile == NULL || pFileOut->hFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

  LARGE_INTEGER fileOffset;
  fileOffset.QuadPart = *offset;

  if (!SetFilePointerEx(pFileIn->hFile, fileOffset, &fileOffset, FILE_BEGIN)) {
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return -1;
  }

  int64_t writeLen = 0;
  uint8_t buffer[_SEND_FILE_STEP_] = {0};

  DWORD bytesRead;
  DWORD bytesWritten;
  for (int64_t len = 0; len < (size - _SEND_FILE_STEP_); len += _SEND_FILE_STEP_) {
    if (!ReadFile(pFileIn->hFile, buffer, _SEND_FILE_STEP_, &bytesRead, NULL)) {
      terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      return writeLen;
    }

    if (bytesRead <= 0) {
      return writeLen;
    } else if (bytesRead < _SEND_FILE_STEP_) {
      if (!WriteFile(pFileOut->hFile, buffer, bytesRead, &bytesWritten, NULL)) {
        terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
        return -1;
      } else {
        return (int64_t)(writeLen + bytesRead);
      }
    } else {
      if (!WriteFile(pFileOut->hFile, buffer, _SEND_FILE_STEP_, &bytesWritten, NULL)) {
        terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
        return -1;
      } else {
        writeLen += _SEND_FILE_STEP_;
      }
    }
  }

  int64_t remain = size - writeLen;
  if (remain > 0) {
    DWORD bytesRead;
    if (!ReadFile(pFileIn->hFile, buffer, (DWORD)remain, &bytesRead, NULL)) {
      terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      return -1;
    }

    if (bytesRead <= 0) {
      return writeLen;
    } else {
      DWORD bytesWritten;
      if (!WriteFile(pFileOut->hFile, buffer, bytesRead, &bytesWritten, NULL)) {
        terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
        return -1;
      } else {
        writeLen += bytesWritten;
      }
    }
  }
  return writeLen;
}

bool errorIsFileNotExist(int32_t code) {
   return code == TAOS_SYSTEM_ERROR(ENOENT) ||
          code == TAOS_SYSTEM_WINAPI_ERROR(ERROR_FILE_NOT_FOUND) ||
          code == TAOS_SYSTEM_WINAPI_ERROR(ERROR_PATH_NOT_FOUND);
}
#else
int taosOpenFileNotStream(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  if ((tdFileOptions & TD_FILE_PRIVATE) != 0 && (tdFileOptions & TD_FILE_CREATE) == 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  int access = O_BINARY;
  access |= (tdFileOptions & TD_FILE_CREATE) ? O_CREAT : 0;
  if ((tdFileOptions & TD_FILE_WRITE) && (tdFileOptions & TD_FILE_READ)) {
    access |= O_RDWR;
  } else if (tdFileOptions & TD_FILE_WRITE) {
    access |= O_WRONLY;
  } else if (tdFileOptions & TD_FILE_READ) {
    access |= O_RDONLY;
  }
  access |= (tdFileOptions & TD_FILE_TRUNC) ? O_TRUNC : 0;
  access |= (tdFileOptions & TD_FILE_APPEND) ? O_APPEND : 0;
  access |= (tdFileOptions & TD_FILE_TEXT) ? O_TEXT : 0;
  access |= (tdFileOptions & TD_FILE_EXCL) ? O_EXCL : 0;
  access |= (tdFileOptions & TD_FILE_CLOEXEC) ? O_CLOEXEC : 0;
  access |= (tdFileOptions & TD_FILE_NOFOLLOW) ? O_NOFOLLOW : 0;

  // The create mode is stated here instead of being left to the process
  // umask, because this is the one place the engine creates files of its
  // own: data, WAL, meta, user, configuration and key files. None of
  // those may be reachable by other local users, so owner-only is the
  // default and the umask may only take bits away from it, never add any.
  // A caller whose file holds no secret - the log files are the only
  // ones - opts in to TD_FILE_SHARE_READ.
  int mode = (S_IRUSR | S_IWUSR);
  if ((tdFileOptions & TD_FILE_SHARE_READ) && !(tdFileOptions & TD_FILE_PRIVATE)) {
    mode = (S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH);
  }

  int fd = open(path, access, mode);
  if (-1 == fd) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return fd;
}

int64_t taosReadFile(TdFilePtr pFile, void *buf, int64_t count) {
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  STUB_RAND_IO_ERR(terrno)
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockRdlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif

  if (pFile->fd < 0) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

  int64_t leftbytes = count;
  int64_t readbytes;
  char   *tbuf = (char *)buf;
  int32_t code = 0;

  while (leftbytes > 0) {
#ifdef WINDOWS
    readbytes = _read(pFile->fd, (void *)tbuf, (uint32_t)leftbytes);
#else
    readbytes = read(pFile->fd, (void *)tbuf, (uint32_t)leftbytes);
#endif
    if (readbytes < 0) {
      if (ERRNO == EINTR) {
        continue;
      } else {
        code = TAOS_SYSTEM_ERROR(ERRNO);
#if FILE_WITH_LOCK
        (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
        terrno = code;
        return -1;
      }
    } else if (readbytes == 0) {
#if FILE_WITH_LOCK
      (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
      return (int64_t)(count - leftbytes);
    }

    leftbytes -= readbytes;
    tbuf += readbytes;
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  return count;
}

int64_t taosWriteFile(TdFilePtr pFile, const void *buf, int64_t count) {
  STUB_RAND_IO_ERR(terrno)
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockWrlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif
  if (pFile->fd < 0) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }

  int64_t nleft = count;
  int64_t nwritten = 0;
  char   *tbuf = (char *)buf;
  int32_t code = 0;

  while (nleft > 0) {
    nwritten = write(pFile->fd, (void *)tbuf, (uint32_t)nleft);
    if (nwritten < 0) {
      if (ERRNO == EINTR) {
        continue;
      }
      code = TAOS_SYSTEM_ERROR(ERRNO);
#if FILE_WITH_LOCK
      (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
      terrno = code;
      return -1;
    }
    nleft -= nwritten;
    tbuf += nwritten;
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  return count;
}

int64_t taosPWriteFile(TdFilePtr pFile, const void *buf, int64_t count, int64_t offset) {
  STUB_RAND_IO_ERR(terrno)
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }

  int32_t code = 0;
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockWrlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif

#if FILE_WITH_LOCK
  if (pFile->fd < 0) {
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
    return 0;
  }
#endif
#ifndef TD_ASTRA
  int64_t ret = pwrite(pFile->fd, buf, count, offset);
  if (-1 == ret) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
#else  // TD_ASTRA_TODO
  int64_t ret = -1;
  int64_t cur = lseek(pFile->fd, 0, SEEK_CUR);
  if (cur < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if (lseek(pFile->fd, offset, SEEK_SET) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if ((ret = write(pFile->fd, buf, count)) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
_exit:
  if (cur >= 0 && lseek(pFile->fd, cur, SEEK_SET) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
#endif
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  if (code) {
    terrno = code;
  }

  return ret;
}

int64_t taosLSeekFile(TdFilePtr pFile, int64_t offset, int32_t whence) {
  if (pFile == NULL || pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockRdlock(&(pFile->rwlock));
  if (lockCode != 0) {
    terrno = lockCode;
    return -1;
  }
#endif

  int32_t code = 0;

  int64_t ret = lseek(pFile->fd, offset, whence);
  if (-1 == ret) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  if (code) {
    terrno = code;
    return -1;
  }

  return ret;
}

int32_t taosFStatFile(TdFilePtr pFile, int64_t *size, int64_t *mtime) {
  if (pFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  if (pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  struct stat fileStat;
  int32_t     code = fstat(pFile->fd, &fileStat);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  if (size != NULL) {
    *size = fileStat.st_size;
  }

  if (mtime != NULL) {
    *mtime = fileStat.st_mtime;
  }

  return 0;
}

#ifndef WINDOWS
int32_t taosFchmodFile(TdFilePtr pFile, int32_t mode) {
  if (pFile == NULL || pFile->fd < 0 || (mode & ~07777) != 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  struct stat info = {0};
  if (fstat(pFile->fd, &info) != 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  if ((info.st_mode & 07777) != mode && fchmod(pFile->fd, mode) != 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
}
#else
// Windows has no fchmod; POSIX permission bits have no direct ACL equivalent.
// Accept the call and return success so callers keep a single code path.
int32_t taosFchmodFile(TdFilePtr pFile, int32_t mode) { return 0; }
#endif

int32_t taosLockFile(TdFilePtr pFile) {
  if (NULL == pFile || pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifndef TD_ASTRA
  int32_t code = (int32_t)flock(pFile->fd, LOCK_EX | LOCK_NB);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
#else // TD_ASTRA_TODO
  struct flock lock;
  lock.l_type = F_WRLCK;
  lock.l_whence = SEEK_SET;
  lock.l_start = 0;
  lock.l_len = 0;
  int32_t code = fcntl(pFile->fd, F_SETLK, &lock);
  if (-1 == code) {
    //    terrno = TAOS_SYSTEM_ERROR(ERRNO); // TD_ASTRA_TODO
    //    return terrno;                     // TD_ASTRA_TODO
  }
#endif
  return 0;
}

int32_t taosUnLockFile(TdFilePtr pFile) {
  if (NULL == pFile || pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifndef TD_ASTRA
  int32_t code = (int32_t)flock(pFile->fd, LOCK_UN | LOCK_NB);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
#else // TD_ASTRA_TODO
  struct flock lock;
  lock.l_type = F_UNLCK;
  lock.l_whence = SEEK_SET;
  lock.l_start = 0;
  lock.l_len = 0;
  int32_t code = fcntl(pFile->fd, F_SETLK, &lock);
  if (-1 == code) {
    //    terrno = TAOS_SYSTEM_ERROR(ERRNO);// TD_ASTRA_TODO
    //    return terrno;// TD_ASTRA_TODO
  }
#endif
  return 0;
}

int32_t taosFtruncateFile(TdFilePtr pFile, int64_t l_size) {
  if (NULL == pFile || pFile->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  int32_t code = ftruncate(pFile->fd, l_size);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
}

int64_t taosFSendFile(TdFilePtr pFileOut, TdFilePtr pFileIn, int64_t *offset, int64_t size) {
  if (pFileOut == NULL || pFileIn == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  if (pFileIn->fd < 0 || pFileOut->fd < 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

#if defined(_TD_DARWIN_64) || defined(TD_ASTRA)  // TD_ASTRA_TODO
  if (lseek(pFileIn->fd, (int32_t)(*offset), 0) < 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return -1;
  }
  int64_t writeLen = 0;
  uint8_t buffer[_SEND_FILE_STEP_] = {0};

  for (int64_t len = 0; len < (size - _SEND_FILE_STEP_); len += _SEND_FILE_STEP_) {
    size_t rlen = read(pFileIn->fd, (void *)buffer, _SEND_FILE_STEP_);
    if (rlen <= 0) {
      return writeLen;
    } else if (rlen < _SEND_FILE_STEP_) {
      write(pFileOut->fd, (void *)buffer, (uint32_t)rlen);
      return (int64_t)(writeLen + rlen);
    } else {
      write(pFileOut->fd, (void *)buffer, _SEND_FILE_STEP_);
      writeLen += _SEND_FILE_STEP_;
    }
  }

  int64_t remain = size - writeLen;
  if (remain > 0) {
    size_t rlen = read(pFileIn->fd, (void *)buffer, (size_t)remain);
    if (rlen <= 0) {
      return writeLen;
    } else {
      write(pFileOut->fd, (void *)buffer, (uint32_t)remain);
      writeLen += remain;
    }
  }
  return writeLen;

#else  // for linux

  int64_t leftbytes = size;
  int64_t sentbytes;

  while (leftbytes > 0) {
#ifdef _TD_ARM_32
    sentbytes = sendfile(pFileOut->fd, pFileIn->fd, (long int *)offset, leftbytes);
#else
    sentbytes = sendfile(pFileOut->fd, pFileIn->fd, offset, leftbytes);
#endif
    if (sentbytes == -1) {
      if (ERRNO == EINTR || ERRNO == EAGAIN || ERRNO == EWOULDBLOCK) {
        continue;
      } else {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return -1;
      }
    } else if (sentbytes == 0) {
      return (int64_t)(size - leftbytes);
    }

    leftbytes -= sentbytes;
  }

  return size;
#endif
}

bool errorIsFileNotExist(int32_t code) { return code == TAOS_SYSTEM_ERROR(ENOENT); }

#endif  // WINDOWS

bool lastErrorIsFileNotExist() {
  return errorIsFileNotExist(terrno);
}

#ifdef WINDOWS
int32_t taosInitPrivateFileSecurity(SPrivateFileSecurity *security) {
  HANDLE  token = NULL;
  DWORD   size = 0;
  int32_t code = 0;
  memset(security, 0, sizeof(*security));
  if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token)) {
    return terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  if (GetTokenInformation(token, TokenUser, NULL, 0, &size) || GetLastError() != ERROR_INSUFFICIENT_BUFFER) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  security->user = taosMemoryMalloc(size);
  if (security->user == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (!GetTokenInformation(token, TokenUser, security->user, size, &size)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  BYTE systemSid[SECURITY_MAX_SID_SIZE];
  BYTE adminsSid[SECURITY_MAX_SID_SIZE];
  DWORD systemSize = sizeof(systemSid);
  DWORD adminsSize = sizeof(adminsSid);
  BOOL isAdmin = FALSE;
  if (!CreateWellKnownSid(WinLocalSystemSid, NULL, systemSid, &systemSize) ||
      !CreateWellKnownSid(WinBuiltinAdministratorsSid, NULL, adminsSid, &adminsSize) ||
      !CheckTokenMembership(NULL, adminsSid, &isAdmin)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  PSID sids[] = {security->user->User.Sid, systemSid, adminsSid};
  size = sizeof(ACL);
  for (size_t i = 0; i < tListLen(sids); ++i) {
    size += sizeof(ACCESS_ALLOWED_ACE) - sizeof(DWORD) + GetLengthSid(sids[i]);
  }
  security->acl = taosMemoryMalloc(size);
  if (security->acl == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (!InitializeAcl(security->acl, size, ACL_REVISION)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  // Services and elevated foreground processes share temporary files; other
  // users receive no access and cannot inherit a permissive parent ACL.
  for (size_t i = 0; i < tListLen(sids); ++i) {
    if (i > 0 && EqualSid(sids[i], sids[0])) continue;
    if (!AddAccessAllowedAceEx(security->acl, ACL_REVISION, 0, FILE_ALL_ACCESS, sids[i])) {
      code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      goto _exit;
    }
  }
  // Use a stable privileged owner when elevated, including for ordinary files.
  // Store the SID in the ACL allocation, whose lifetime matches the descriptor.
  void *ownerAce = NULL;
  PSID ownerSid = isAdmin ? (PSID)adminsSid : security->user->User.Sid;
  for (DWORD i = 0; i < security->acl->AceCount; ++i) {
    void *ace = NULL;
    if (!GetAce(security->acl, i, &ace)) {
      code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      goto _exit;
    }
    if (EqualSid(&((ACCESS_ALLOWED_ACE *)ace)->SidStart, ownerSid)) {
      ownerAce = ace;
      break;
    }
  }
  if (ownerAce == NULL) {
    code = TAOS_SYSTEM_WINAPI_ERROR(ERROR_INVALID_ACL);
    goto _exit;
  }
  if (!InitializeSecurityDescriptor(&security->descriptor, SECURITY_DESCRIPTOR_REVISION) ||
      !SetSecurityDescriptorOwner(&security->descriptor, &((ACCESS_ALLOWED_ACE *)ownerAce)->SidStart, FALSE) ||
      !SetSecurityDescriptorDacl(&security->descriptor, TRUE, security->acl, FALSE) ||
      !SetSecurityDescriptorControl(&security->descriptor, SE_DACL_PROTECTED, SE_DACL_PROTECTED)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  security->attributes.nLength = sizeof(SECURITY_ATTRIBUTES);
  security->attributes.lpSecurityDescriptor = &security->descriptor;
  security->attributes.bInheritHandle = FALSE;
_exit:
  CloseHandle(token);
  if (code != 0) {
    taosFreePrivateFileSecurity(security);
    terrno = code;
  }
  return code;
}

void taosFreePrivateFileSecurity(SPrivateFileSecurity *security) {
  taosMemoryFreeClear(security->acl);
  taosMemoryFreeClear(security->user);
}

static int32_t taosCheckDefaultDirectoryOwner(PSID owner) {
  HANDLE token = NULL;
  if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token)) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  union {
    TOKEN_OWNER owner;
    char        buffer[sizeof(TOKEN_OWNER) + SECURITY_MAX_SID_SIZE];
  } info = {0};
  DWORD   size = 0;
  int32_t code = 0;
  if (!GetTokenInformation(token, TokenOwner, &info, sizeof(info), &size)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  } else if (!EqualSid(owner, info.owner.Owner)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(ERROR_ACCESS_DENIED);
  }
  CloseHandle(token);
  return code;
}

static int32_t taosCheckTrustedFileOwner(PSID owner) {
  if (IsWellKnownSid(owner, WinLocalSystemSid) ||
      IsWellKnownSid(owner, WinBuiltinAdministratorsSid)) return 0;

  // Older foreground processes used an individual administrator SID as owner.
  // Resolve its group membership, rather than trusting any foreign account.
  AUTHZ_RESOURCE_MANAGER_HANDLE manager = NULL;
  AUTHZ_CLIENT_CONTEXT_HANDLE context = NULL;
  TOKEN_GROUPS *groups = NULL;
  LUID identifier = {0};
  DWORD size = 0;
  int32_t code = TAOS_SYSTEM_WINAPI_ERROR(ERROR_ACCESS_DENIED);
  if (!AuthzInitializeResourceManager(AUTHZ_RM_FLAG_NO_AUDIT, NULL, NULL, NULL, NULL, &manager) ||
      !AuthzInitializeContextFromSid(0, owner, manager, NULL, identifier, NULL, &context)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  if (!AuthzGetInformationFromContext(context, AuthzContextInfoGroupsSids, 0, &size, NULL)) {
    DWORD error = GetLastError();
    if (error != ERROR_INSUFFICIENT_BUFFER) {
      code = TAOS_SYSTEM_WINAPI_ERROR(error);
      goto _exit;
    }
  }
  if (size == 0) {
    code = TAOS_SYSTEM_WINAPI_ERROR(ERROR_INVALID_DATA);
    goto _exit;
  }
  groups = taosMemoryMalloc(size);
  if (groups == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (!AuthzGetInformationFromContext(context, AuthzContextInfoGroupsSids, size, &size, groups)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  for (DWORD i = 0; i < groups->GroupCount; ++i) {
    if (IsWellKnownSid(groups->Groups[i].Sid, WinBuiltinAdministratorsSid) &&
        (groups->Groups[i].Attributes & SE_GROUP_ENABLED) &&
        !(groups->Groups[i].Attributes & SE_GROUP_USE_FOR_DENY_ONLY)) {
      code = 0;
      break;
    }
  }
_exit:
  taosMemoryFree(groups);
  if (context != NULL) AuthzFreeContext(context);
  if (manager != NULL) AuthzFreeResourceManager(manager);
  return code;
}

int32_t taosCheckPrivateFileHandle(HANDLE handle, bool directory, PSID owner) {
  BY_HANDLE_FILE_INFORMATION info = {0};
  if (!GetFileInformationByHandle(handle, &info)) return terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  if ((info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) ||
      !!(info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != directory || GetFileType(handle) != FILE_TYPE_DISK) {
    return terrno = TSDB_CODE_INVALID_PARA;
  }
  PSID                 actualOwner = NULL;
  PSECURITY_DESCRIPTOR descriptor = NULL;
  DWORD                error =
      GetSecurityInfo(handle, SE_FILE_OBJECT, OWNER_SECURITY_INFORMATION, &actualOwner, NULL, NULL, NULL, &descriptor);
  int32_t code = error == ERROR_SUCCESS ? 0 : TAOS_SYSTEM_WINAPI_ERROR(error);
  if (code == 0 && (actualOwner == NULL || !EqualSid(owner, actualOwner))) {
    // Existing Windows directories may use the token's default group owner.
    code = directory && actualOwner != NULL ? taosCheckDefaultDirectoryOwner(actualOwner)
                                            : TAOS_SYSTEM_WINAPI_ERROR(ERROR_ACCESS_DENIED);
    if (code != 0 && actualOwner != NULL) code = taosCheckTrustedFileOwner(actualOwner);
  }
  if (descriptor != NULL) LocalFree(descriptor);
  if (code != 0) terrno = code;
  return code;
}
#endif

TdFilePtr taosOpenPrivateFile(const char *path, int32_t flags) {
  const int32_t allowed = TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_READ | TD_FILE_WRITE;
  bool          create = (flags & TD_FILE_CREATE) != 0;
  if (path == NULL || path[0] == 0 || (flags & ~allowed) ||
      (create ? (!(flags & TD_FILE_EXCL) || !(flags & (TD_FILE_READ | TD_FILE_WRITE))) : flags != TD_FILE_READ)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  int32_t   code = 0;
  TdFilePtr file = NULL;
#ifdef WINDOWS
  SPrivateFileSecurity security = {0};
  code = taosInitPrivateFileSecurity(&security);
  if (code != 0) return NULL;
  DWORD access = READ_CONTROL;
  if (flags & TD_FILE_READ) access |= GENERIC_READ;
  if (flags & TD_FILE_WRITE) access |= GENERIC_WRITE;
  HANDLE handle = CreateFileA(path, access, FILE_SHARE_READ | FILE_SHARE_WRITE, create ? &security.attributes : NULL,
                              create ? CREATE_NEW : OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, NULL);
  if (handle == INVALID_HANDLE_VALUE) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  } else {
    code = taosCheckPrivateFileHandle(handle, false, security.user->User.Sid);
  }
  taosFreePrivateFileSecurity(&security);
  if (handle == INVALID_HANDLE_VALUE) {
    terrno = code;
    return NULL;
  }
  if (code != 0) goto _exit;
#else
  int access = (flags & TD_FILE_WRITE) ? ((flags & TD_FILE_READ) ? O_RDWR : O_WRONLY) : O_RDONLY;
  int fd = open(path, access | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK | (create ? O_CREAT | O_EXCL : 0), 0600);
  if (fd < 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return NULL;
  }
  struct stat info = {0};
  if (fstat(fd, &info) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if (!S_ISREG(info.st_mode) || info.st_uid != geteuid()) {
    code = TAOS_SYSTEM_ERROR(EACCES);
    goto _exit;
  }
  if (create && fchmod(fd, 0600) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
#endif
  file = taosMemoryCalloc(1, sizeof(TdFile));
  if (file == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
#if FILE_WITH_LOCK
  code = taosThreadRwlockInit(&file->rwlock, NULL);
  if (code != 0) goto _exit;
#endif
#ifdef WINDOWS
  file->hFile = handle;
  file->tdFileOptions = flags;
#else
  file->fd = fd;
#endif
  return file;
_exit:
#ifdef WINDOWS
  CloseHandle(handle);
  if (create) DeleteFileA(path);
#else
  (void)close(fd);
  if (create) {
    TAOS_SKIP_ERROR(taosRemoveFile(path));
  }
#endif
  taosMemoryFree(file);
  terrno = code;
  return NULL;
}

#ifdef WINDOWS
static int32_t taosCreateTempHandle(const char *dir, const char *name,
                                    TdFilePtr file) {
  typedef NTSTATUS(NTAPI * CreateFileFn)(
      PHANDLE, ACCESS_MASK, POBJECT_ATTRIBUTES, PIO_STATUS_BLOCK,
      PLARGE_INTEGER, ULONG, ULONG, ULONG, ULONG, PVOID, ULONG);
  typedef ULONG(NTAPI * StatusToErrorFn)(NTSTATUS);
  HMODULE module = GetModuleHandleA("ntdll.dll");
  CreateFileFn createFile = module == NULL ? NULL :
      (CreateFileFn)GetProcAddress(module, "NtCreateFile");
  StatusToErrorFn statusToError = module == NULL ? NULL :
      (StatusToErrorFn)GetProcAddress(module, "RtlNtStatusToDosError");
  if (createFile == NULL || statusToError == NULL) {
    return TAOS_SYSTEM_WINAPI_ERROR(ERROR_PROC_NOT_FOUND);
  }
  SPrivateFileSecurity security = {0};
  int32_t code = taosInitPrivateFileSecurity(&security);
  if (code != 0) return code;
  DWORD access = FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES;
  DWORD sharing = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
  DWORD flags = FILE_FLAG_BACKUP_SEMANTICS;
  HANDLE parent = CreateFileA(dir, access, sharing, NULL, OPEN_EXISTING,
                              flags, NULL);
  if (parent == INVALID_HANDLE_VALUE) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  BY_HANDLE_FILE_INFORMATION info = {0};
  if (!GetFileInformationByHandle(parent, &info)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  } else if (!(info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY)) {
    code = TAOS_SYSTEM_WINAPI_ERROR(ERROR_DIRECTORY);
  }
  if (code == 0) {
    WCHAR wideName[PATH_MAX];
    int length = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, name, -1,
                                    wideName, PATH_MAX);
    if (length == 0) {
      code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    } else {
      UNICODE_STRING unicode = {0};
      unicode.Buffer = wideName;
      unicode.Length = (USHORT)((length - 1) * sizeof(WCHAR));
      unicode.MaximumLength = (USHORT)(length * sizeof(WCHAR));
      OBJECT_ATTRIBUTES attributes = {0};
      attributes.Length = sizeof(attributes);
      attributes.RootDirectory = parent;
      attributes.ObjectName = &unicode;
      attributes.SecurityDescriptor = &security.descriptor;
      IO_STATUS_BLOCK status = {0};
      HANDLE handle = NULL;
      // RootDirectory pins path resolution to the opened directory, just
      // as openat does on POSIX. Do not reopen by a full pathname.
      NTSTATUS result = createFile(
          &handle, GENERIC_READ | GENERIC_WRITE | DELETE | SYNCHRONIZE |
          READ_CONTROL, &attributes, &status, NULL, FILE_ATTRIBUTE_TEMPORARY,
          0, FILE_CREATE, FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT |
          FILE_SYNCHRONOUS_IO_NONALERT | FILE_DELETE_ON_CLOSE, NULL, 0);
      if (result < 0) {
        code = TAOS_SYSTEM_WINAPI_ERROR(statusToError(result));
      } else {
        file->hFile = handle;
        file->tdFileOptions = TD_FILE_READ | TD_FILE_WRITE | TD_FILE_AUTO_DEL;
      }
    }
  }
_exit:
  if (parent != INVALID_HANDLE_VALUE) CloseHandle(parent);
  taosFreePrivateFileSecurity(&security);
  return code;
}
#else
static int32_t taosCreateTempHandle(const char *dir, const char *name,
                                    TdFilePtr file) {
  // Resolve the configured path once; all child operations use this handle.
  int parent = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (parent < 0) return TAOS_SYSTEM_ERROR(ERRNO);
  int32_t code = 0;
  int directory = -1;
  int fd = -1;
  char privateName[64] = {0};
  bool created = false;
  bool fileLinked = false;
  for (int32_t attempt = 0; attempt < 32; ++attempt) {
    char uuid[37] = {0};
    code = taosGetSystemUUIDLimit36(uuid, sizeof(uuid));
    if (code != 0) goto _exit;
    (void)snprintf(privateName, sizeof(privateName), "tdengine-query-%s",
                   uuid);
    if (mkdirat(parent, privateName, 0700) == 0) {
      created = true;
      break;
    }
    code = TAOS_SYSTEM_ERROR(ERRNO);
    if (ERRNO != EEXIST) goto _exit;
  }
  if (!created) goto _exit;
  directory = openat(parent, privateName,
                     O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (directory < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  struct stat info = {0};
  if (fstat(directory, &info) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if (info.st_uid != geteuid() || (info.st_mode & 0777) != 0700) {
    code = TAOS_SYSTEM_ERROR(EACCES);
    goto _exit;
  }
  fd = openat(directory, name, O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW |
              O_CLOEXEC, 0600);
  if (fd < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  fileLinked = true;
  if (fchmod(fd, 0600) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if (unlinkat(directory, name, 0) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  fileLinked = false;
  code = 0;
_exit:
  if (fileLinked && unlinkat(directory, name, 0) != 0 && ERRNO != ENOENT) {
    int cleanupError = ERRNO;
    uWarn("failed to remove temporary file:%s/%s/%s, reason:%s", dir,
          privateName, name, strerror(cleanupError));
  }
  if (directory >= 0) (void)close(directory);
  if (created && unlinkat(parent, privateName, AT_REMOVEDIR) != 0 &&
      ERRNO != ENOENT) {
    int cleanupError = ERRNO;
    uWarn("failed to remove temporary directory:%s/%s, reason:%s", dir,
          privateName, strerror(cleanupError));
  }
  (void)close(parent);
  if (code != 0) {
    if (fd >= 0) (void)close(fd);
  } else {
    file->fd = fd;
  }
  return code;
}
#endif

TdFilePtr taosOpenTempFile(const char *dir, const char *prefix) {
  if (dir == NULL || dir[0] == 0 || strlen(dir) >= PATH_MAX ||
      prefix == NULL || prefix[0] == 0 ||
      strlen(prefix) > TD_TMP_FILE_PREFIX_MAX_LEN ||
      strpbrk(prefix, "/\\:") != NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  char directory[PATH_MAX];
  memcpy(directory, dir, strlen(dir) + 1);
  size_t length = strlen(directory);
  // Normalize separators without changing a filesystem root.
  while (length > 1 && (directory[length - 1] == '/'
#ifdef WINDOWS
                        || directory[length - 1] == '\\'
#endif
                        )) {
#ifdef WINDOWS
    if (length == 3 && directory[1] == ':') break;
#endif
    directory[--length] = 0;
  }
  char uuid[37] = {0};
  int32_t code = taosGetSystemUUIDLimit36(uuid, sizeof(uuid));
  if (code != 0) {
    terrno = code;
    return NULL;
  }
  char name[PATH_MAX];
  int count = snprintf(name, sizeof(name), "%s-%s", prefix, uuid);
  if (count < 0 || count >= sizeof(name)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  TdFilePtr file = taosMemoryCalloc(1, sizeof(TdFile));
  if (file == NULL) return NULL;
  code = taosThreadRwlockInit(&file->rwlock, NULL);
  if (code != 0) {
    taosMemoryFree(file);
    terrno = code;
    return NULL;
  }
  code = taosCreateTempHandle(directory, name, file);
  if (code != 0) {
    (void)taosThreadRwlockDestroy(&file->rwlock);
    taosMemoryFree(file);
    terrno = code;
    return NULL;
  }
  return file;
}

int32_t taosCheckPrivateSocket(const char *path) {
  if (path == NULL || path[0] == 0) return terrno = TSDB_CODE_INVALID_PARA;
#ifdef WINDOWS
  return 0;
#else
  struct stat info = {0};
  if (lstat(path, &info) != 0) return terrno = TAOS_SYSTEM_ERROR(ERRNO);
  if (!S_ISSOCK(info.st_mode) || info.st_uid != geteuid()) return terrno = TAOS_SYSTEM_ERROR(EACCES);
  return 0;
#endif
}

TdFilePtr taosOpenFile(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (taosFileRejectsStreamOptions(tdFileOptions, (tdFileOptions & TD_FILE_STREAM) != 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (taosFileRejectsPrivateWithoutCreate(tdFileOptions)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  STUB_RAND_IO_ERR(NULL)
  FILE *fp = NULL;
#ifdef WINDOWS
  HANDLE hFile = NULL;
#else
  int fd = -1;
#endif
  if (tdFileOptions & TD_FILE_STREAM) {
    fp = taosOpenFileForStream(path, tdFileOptions);
    if (fp == NULL) return NULL;
  } else {
#ifdef WINDOWS
    hFile = taosOpenFileNotStream(path, tdFileOptions);
    if (hFile == INVALID_HANDLE_VALUE) return NULL;
#else
    fd = taosOpenFileNotStream(path, tdFileOptions);
    if (fd == -1) return NULL;
#endif
  }

  TdFilePtr pFile = (TdFilePtr)taosMemoryCalloc(1, sizeof(TdFile));
  if (pFile == NULL) {
#ifdef WINDOWS
    if (hFile != NULL) CloseHandle(hFile);
#else
    if (fd >= 0) (void)close(fd);
#endif
    if (fp != NULL) (void)fclose(fp);
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockInit(&(pFile->rwlock), NULL);
  if (lockCode != 0) {
#ifdef WINDOWS
    if (hFile != INVALID_HANDLE_VALUE && hFile != NULL) CloseHandle(hFile);
#else
    if (fd >= 0) (void)close(fd);
#endif
    if (fp != NULL) (void)fclose(fp);
    taosMemoryFree(pFile);
    terrno = lockCode;
    return NULL;
  }
#endif
  pFile->fp = fp;

#ifdef WINDOWS
  pFile->hFile = hFile;
  pFile->tdFileOptions = tdFileOptions;
  // do nothing, since the property of pmode is set with _O_TEMPORARY; the OS will recycle
  // the file handle, as well as the space on disk.
#else
  pFile->fd = fd;
  // Remove it instantly, so when the program exits normally/abnormally, the file
  // will be automatically remove by OS.
  if (tdFileOptions & TD_FILE_AUTO_DEL) {
    if (-1 == unlink(path)) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
#if FILE_WITH_LOCK
      (void)taosThreadRwlockDestroy(&(pFile->rwlock));
#endif
      (void)close(fd);
      taosMemoryFree(pFile);
      return NULL;
    }
  }
#endif

  return pFile;
}

int32_t taosCloseFile(TdFilePtr *ppFile) {
  int32_t code = 0;
  if (ppFile == NULL || *ppFile == NULL) {
    return 0;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockWrlock(&((*ppFile)->rwlock));
#endif
  if ((*ppFile)->fp != NULL) {
    TAOS_UNUSED(fflush((*ppFile)->fp));
    TAOS_UNUSED(fclose((*ppFile)->fp));
    (*ppFile)->fp = NULL;
  }
#ifdef WINDOWS
  if ((*ppFile)->hFile != NULL) {
    // FlushFileBuffers((*ppFile)->hFile);
    if (!CloseHandle((*ppFile)->hFile)) {
      terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      code = -1;
    }
    (*ppFile)->hFile = NULL;
#else
  if ((*ppFile)->fd >= 0) {
    // warning: never fsync silently in base lib
    /*fsync((*ppFile)->fd);*/
    code = close((*ppFile)->fd);
    if (-1 == code) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
    }
    (*ppFile)->fd = -1;
#endif
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&((*ppFile)->rwlock));
  (void)taosThreadRwlockDestroy(&((*ppFile)->rwlock));
#endif
  taosMemoryFree(*ppFile);
  *ppFile = NULL;
  return code;
}

int64_t taosPReadFile(TdFilePtr pFile, void *buf, int64_t count, int64_t offset) {
  STUB_RAND_IO_ERR(terrno)
  if (pFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

  int32_t code = 0;

#ifdef WINDOWS
#if FILE_WITH_LOCK
  (void)taosThreadRwlockRdlock(&(pFile->rwlock));
#endif

  if (pFile->hFile == NULL) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

  DWORD      ret = 0;
  OVERLAPPED ol = {0};
  ol.OffsetHigh = (uint32_t)((offset & 0xFFFFFFFF00000000LL) >> 0x20);
  ol.Offset = (uint32_t)(offset & 0xFFFFFFFFLL);

  SetLastError(0);
  BOOL result = ReadFile(pFile->hFile, buf, count, &ret, &ol);
  if (!result && GetLastError() != ERROR_HANDLE_EOF) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    ret = -1;
  }
#else
#if FILE_WITH_LOCK
  (void)taosThreadRwlockRdlock(&(pFile->rwlock));
#endif

  if (pFile->fd < 0) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
#ifndef TD_ASTRA
  int64_t ret = pread(pFile->fd, buf, count, offset);
  if (-1 == ret) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
#else  // TD_ASTRA_TODO
  int64_t ret = -1;
  int64_t cur = lseek(pFile->fd, 0, SEEK_CUR);
  if (cur < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if (lseek(pFile->fd, offset, SEEK_SET) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
  if ((ret = read(pFile->fd, buf, count)) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    goto _exit;
  }
_exit:
  if (cur >= 0 && lseek(pFile->fd, cur, SEEK_SET) < 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
#endif
#endif
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  if (code) {
    terrno = code;
    return -1;
  }

  return ret;
}

int32_t taosFsyncFile(TdFilePtr pFile) {
  if (pFile == NULL) {
    return 0;
  }

  int32_t code = 0;
  // this implementation is WRONG
  // fflush is not a replacement of fsync
  if (pFile->fp != NULL) {
    code = fflush(pFile->fp);
    if (0 != code) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      return terrno;
    }

    return 0;
  }

#ifdef WINDOWS
  if (pFile->hFile != NULL) {
    if (pFile->tdFileOptions & TD_FILE_WRITE_THROUGH) {
      return 0;
    }
    bool ret = FlushFileBuffers(pFile->hFile);
    if (!ret) {
      terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
      return terrno;
    }
    return 0;
  }
#else
  if (pFile->fd >= 0) {
    code = fsync(pFile->fd);
    if (-1 == code) {
#ifndef TD_ASTRA
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
#else
      terrno = 0;  // TD_ASTRA_TODO
#endif
      return terrno;
    }
  }
#endif

  return 0;
}

void taosFprintfFile(TdFilePtr pFile, const char *format, ...) {
  if (pFile == NULL || pFile->fp == NULL) {
    return;
  }
  va_list ap;
  va_start(ap, format);
  (void)vfprintf(pFile->fp, format, ap);
  va_end(ap);
}

bool taosValidFile(TdFilePtr pFile) {
#ifdef WINDOWS
  return pFile != NULL && pFile->hFile != NULL;
#else
  return pFile != NULL && pFile->fd > 0;
#endif
}

int32_t taosUmaskFile(int32_t maskVal) {
#ifdef WINDOWS
  return 0;
#else
  return umask(maskVal);
#endif
}

int64_t taosGetLineFile(TdFilePtr pFile, char **__restrict ptrBuf) {
  int64_t ret = -1;
  int32_t code = 0;

  if (pFile == NULL || ptrBuf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    goto END;
  }
  if (*ptrBuf != NULL) {
    taosMemoryFreeClear(*ptrBuf);
  }

  if (pFile->fp == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    goto END;
  }

#if FILE_WITH_LOCK
  (void)taosThreadRwlockRdlock(&(pFile->rwlock));
#endif

#ifdef WINDOWS
  size_t bufferSize = 512;
  *ptrBuf = taosMemoryMalloc(bufferSize);
  if (*ptrBuf == NULL) {
    goto END;
  }

  size_t bytesRead = 0;
  size_t totalBytesRead = 0;

  while (1) {
    char *result = fgets(*ptrBuf + totalBytesRead, bufferSize - totalBytesRead, pFile->fp);
    if (result == NULL) {
      if (feof(pFile->fp)) {
        break;
      } else {
        ret = -1;
        terrno = TAOS_SYSTEM_ERROR(ferror(pFile->fp));
        taosMemoryFreeClear(*ptrBuf);
        goto END;
      }
    }
    bytesRead = strlen(*ptrBuf + totalBytesRead);
    totalBytesRead += bytesRead;

    if (totalBytesRead < bufferSize - 1 || (*ptrBuf)[totalBytesRead - 1] == '\n') {
      break;
    }

    bufferSize += 512;
    void *newBuf = taosMemoryRealloc(*ptrBuf, bufferSize);
    if (newBuf == NULL) {
      taosMemoryFreeClear(*ptrBuf);
      goto END;
    }

    *ptrBuf = newBuf;
  }

  (*ptrBuf)[totalBytesRead] = '\0';
  ret = (totalBytesRead > 0 ? totalBytesRead : -1); // -1 means EOF
#elif defined(TD_ASTRA)
  size_t bufsize = 128;
  if (*ptrBuf == NULL) {
    *ptrBuf = (char *)taosMemoryMalloc(bufsize);
    if (*ptrBuf == NULL) {
      goto END;
    }
  }
  size_t pos = 0;
  int    c;
  while ((c = fgetc(pFile->fp)) != EOF) {
    if (pos + 1 >= bufsize) {
      size_t new_size = bufsize << 1;
      char  *new_line = (char *)taosMemoryRealloc(*ptrBuf, new_size);
      if (new_line == NULL) {
        goto END;
      }
      *ptrBuf = new_line;
      bufsize = new_size;
    }
    (*ptrBuf)[pos++] = (char)c;
    if (c == '\n') {
      break;
    }
  }
  if (pos == 0 && c == EOF) {
    goto END;
  }
  (*ptrBuf)[pos] = '\0';
  ret = pos;
#else
  size_t len = 0;
  ret = getline(ptrBuf, &len, pFile->fp);
  if (-1 == ret) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
#endif

END:

#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif

  return ret;
}

int64_t taosGetsFile(TdFilePtr pFile, int32_t maxSize, char *__restrict buf) {
  if (pFile == NULL || buf == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  if (pFile->fp == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  if (fgets(buf, maxSize, pFile->fp) == NULL) {
    if (feof(pFile->fp)) {
      return 0;
    } else {
      terrno = TAOS_SYSTEM_ERROR(ferror(pFile->fp));
      return terrno;
    }
  }

  return strlen(buf);
}

int32_t taosEOFFile(TdFilePtr pFile) {
  if (pFile == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  if (pFile->fp == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }

  return feof(pFile->fp);
}

bool taosCheckAccessFile(const char *pathname, int32_t tdFileAccessOptions) {
  if (pathname == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;  // invalid parameter
  }
  int flags = 0;

  if (tdFileAccessOptions & TD_FILE_ACCESS_EXIST_OK) {
    flags |= F_OK;
  }

  if (tdFileAccessOptions & TD_FILE_ACCESS_READ_OK) {
    flags |= R_OK;
  }

  if (tdFileAccessOptions & TD_FILE_ACCESS_WRITE_OK) {
    flags |= W_OK;
  }

  if (tdFileAccessOptions & TD_FILE_ACCESS_EXEC_OK) {
    flags |= X_OK;
  }
#ifdef WINDOWS
  return _access(pathname, flags) == 0;
#else
  return access(pathname, flags) == 0;
#endif
}

bool taosCheckExistFile(const char *pathname) { return taosCheckAccessFile(pathname, TD_FILE_ACCESS_EXIST_OK); };

static int32_t taosCompressFileImpl(TdFilePtr pSrcFile, char *destFileName,
                                  int32_t mode) {
  OS_PARAM_CHECK(pSrcFile);
  OS_PARAM_CHECK(destFileName);
  int32_t compressSize = 163840;
  int32_t ret = 0;
  gzFile  dstFp = NULL;
  int     fd = -1;

  char *data = taosMemoryMalloc(compressSize);
  if (NULL == data) {
    return terrno;
  }

  int access = O_BINARY | O_WRONLY | O_TRUNC | O_CREAT;
#ifdef WINDOWS
  int32_t pmode = _S_IREAD | _S_IWRITE;
#else
  // The destination normally sits next to the source in a directory that other users may be able to write to,
  // so an entry planted at this name must not make us truncate whatever it points to. O_EXCL refuses to reuse
  // an existing entry and O_NOFOLLOW refuses to follow a symbolic link.
  // Without an explicit mode, archives retain the owner-only creation default.
  access |= O_EXCL | O_NOFOLLOW;
  int32_t pmode = S_IRUSR | S_IWUSR;
  if (mode >= 0) pmode = mode;
#endif
  fd = open(destFileName, access, pmode);
#ifndef WINDOWS
  if (-1 == fd && ERRNO == EEXIST) {
    // A destination already exists: it is either an archive left behind by an earlier failed run, a file of
    // the attacker's own, or a symbolic link planted at this name. Removing it unlinks the entry itself
    // without touching what a link points to, and the retry below is still O_EXCL|O_NOFOLLOW, so an entry
    // planted again in the meantime only makes the retry fail.
    (void)remove(destFileName);
    fd = open(destFileName, access, pmode);
  }
#endif
  if (-1 == fd) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    ret = terrno;
    goto cmp_end;
  }
#ifndef WINDOWS
  if (mode >= 0 && fchmod(fd, mode) != 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    ret = terrno;
    goto cmp_end;
  }
#endif

  // Both gzclose() and close() will close the associated fd, so they need to have different fds.
  FileFd gzFd = dup(fd);
  if (-1 == gzFd) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    ret = terrno;
    goto cmp_end;
  }
  dstFp = gzdopen(gzFd, "wb6f");
  if (dstFp == NULL) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    ret = terrno;
    (void)close(gzFd);
    goto cmp_end;
  }

  while (1) {
    int64_t readLen = taosReadFile(pSrcFile, data, compressSize);
    if (readLen < 0) {
      ret = terrno;
      goto cmp_end;
    }
    if (readLen == 0) break;
    if (gzwrite(dstFp, data, (int32_t)readLen) == 0) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      ret = terrno;
      goto cmp_end;
    }
  }

cmp_end:

  if (fd >= 0) {
    TAOS_SKIP_ERROR(close(fd));
  }
  if (dstFp) {
    TAOS_SKIP_ERROR(gzclose(dstFp));
  }
  taosMemoryFree(data);
  return ret;
}

int32_t taosCompressFile(TdFilePtr pSrcFile, char *destFileName) {
  return taosCompressFileImpl(pSrcFile, destFileName, -1);
}

#ifndef WINDOWS
int32_t taosCompressFileWithMode(TdFilePtr pSrcFile, char *destFileName,
                               int32_t mode) {
  if ((mode & ~07777) != 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  return taosCompressFileImpl(pSrcFile, destFileName, mode);
}
#endif

int32_t taosSetFileHandlesLimit() {
#ifdef WINDOWS
  const int max_handles = 8192;
  int       res = _setmaxstdio(max_handles);
  return res == max_handles ? 0 : -1;
#endif
  return 0;
}

int32_t taosLinkFile(char *src, char *dst) {
#ifndef WINDOWS
  if (-1 == link(src, dst)) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
#endif
  return 0;
}

#ifdef WINDOWS
// Create an NTFS directory junction (mount point) from linkpath -> target.
// Junctions do not require elevated privileges or Developer Mode, unlike symlinks.
static int32_t taosCreateJunction(const char *target, const char *linkpath) {
  char fullTarget[MAX_PATH] = {0};
  if (GetFullPathNameA(target, MAX_PATH, fullTarget, NULL) == 0) {
    return (terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError()));
  }
  if (!CreateDirectoryA(linkpath, NULL)) {
    return (terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError()));
  }
  HANDLE hDir = CreateFileA(linkpath, GENERIC_WRITE, 0, NULL, OPEN_EXISTING,
                            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, NULL);
  if (hDir == INVALID_HANDLE_VALUE) {
    RemoveDirectoryA(linkpath);
    return (terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError()));
  }
  // Build the substitute name: \??\<fullTarget>  (NT path prefix for junctions)
  WCHAR wTarget[MAX_PATH] = {0};
  WCHAR wSubst[MAX_PATH + 4] = {0};
  MultiByteToWideChar(CP_ACP, 0, fullTarget, -1, wTarget, MAX_PATH);
  wsprintfW(wSubst, L"\\??\\%s", wTarget);
  int substLen = (int)wcslen(wSubst) * (int)sizeof(WCHAR);
  int printLen = (int)wcslen(wTarget) * (int)sizeof(WCHAR);
  // Reparse data buffer layout for IO_REPARSE_TAG_MOUNT_POINT:
  //   ULONG  ReparseTag
  //   USHORT ReparseDataLength
  //   USHORT Reserved
  //   USHORT SubstituteNameOffset
  //   USHORT SubstituteNameLength
  //   USHORT PrintNameOffset
  //   USHORT PrintNameLength
  //   WCHAR  PathBuffer[...]  (SubstituteName\0 + PrintName\0)
  int headerSize = 8;   // ReparseTag(4) + ReparseDataLength(2) + Reserved(2)
  int fixedSize = 8;    // SubstNameOff(2) + SubstNameLen(2) + PrintNameOff(2) + PrintNameLen(2)
  int pathBufSize = substLen + (int)sizeof(WCHAR) + printLen + (int)sizeof(WCHAR);
  int totalSize = headerSize + fixedSize + pathBufSize;
  char *buf = (char *)taosMemoryCalloc(1, totalSize);
  if (buf == NULL) {
    CloseHandle(hDir);
    RemoveDirectoryA(linkpath);
    return (terrno = TSDB_CODE_OUT_OF_MEMORY);
  }
  *(ULONG *)(buf + 0) = IO_REPARSE_TAG_MOUNT_POINT;       // ReparseTag
  *(USHORT *)(buf + 4) = (USHORT)(fixedSize + pathBufSize); // ReparseDataLength
  *(USHORT *)(buf + 6) = 0;                                 // Reserved
  *(USHORT *)(buf + 8) = 0;                                 // SubstituteNameOffset
  *(USHORT *)(buf + 10) = (USHORT)substLen;                  // SubstituteNameLength
  *(USHORT *)(buf + 12) = (USHORT)(substLen + sizeof(WCHAR)); // PrintNameOffset
  *(USHORT *)(buf + 14) = (USHORT)printLen;                  // PrintNameLength
  memcpy(buf + headerSize + fixedSize, wSubst, substLen);
  memcpy(buf + headerSize + fixedSize + substLen + sizeof(WCHAR), wTarget, printLen);
  DWORD bytesReturned = 0;
  BOOL ok = DeviceIoControl(hDir, FSCTL_SET_REPARSE_POINT, buf, totalSize, NULL, 0, &bytesReturned, NULL);
  DWORD jErr = ok ? 0 : GetLastError();
  taosMemoryFree(buf);
  CloseHandle(hDir);
  if (!ok) {
    RemoveDirectoryA(linkpath);
    return (terrno = TAOS_SYSTEM_WINAPI_ERROR(jErr));
  }
  return 0;
}
#endif

int32_t taosSymLink(const char *target, const char *linkpath) {
#ifdef WINDOWS
  DWORD attributes = GetFileAttributesA(target);
  BOOL  isDir = (attributes != INVALID_FILE_ATTRIBUTES) && (attributes & FILE_ATTRIBUTE_DIRECTORY);
  DWORD flags = isDir ? SYMBOLIC_LINK_FLAG_DIRECTORY : 0;
  // Try symlink with unprivileged flag first (requires Developer Mode on Win10 1703+)
  if (!CreateSymbolicLinkA(linkpath, target, flags | 0x2 /*SYMBOLIC_LINK_FLAG_ALLOW_UNPRIVILEGED_CREATE*/)) {
    DWORD err = GetLastError();
    if (err == ERROR_INVALID_PARAMETER) {
      // Flag not supported on older Windows, retry without it
      if (!CreateSymbolicLinkA(linkpath, target, flags)) {
        err = GetLastError();
      } else {
        err = 0;
      }
    }
    if (err == ERROR_PRIVILEGE_NOT_HELD && isDir) {
      // Symlink requires elevation or Developer Mode; fall back to directory junction
      // which does not require special privileges on NTFS.
      return taosCreateJunction(target, linkpath);
    } else if (err != 0) {
      return (terrno = TAOS_SYSTEM_WINAPI_ERROR(err));
    }
  }
#else
  if (symlink(target, linkpath) == -1) {
    return (terrno = TAOS_SYSTEM_ERROR(ERRNO));
  }
#endif
  return 0;
}

FILE *taosOpenCFile(const char *filename, const char *mode) {
  if (filename == NULL || mode == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  STUB_RAND_IO_ERR(NULL)
  FILE *f = fopen(filename, mode);
  if (NULL == f) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return f;
}

int taosSeekCFile(FILE *file, int64_t offset, int whence) {
  if (NULL == file) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifdef WINDOWS
  return _fseeki64(file, offset, whence);
#else
  int     code = fseeko(file, offset, whence);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    code = terrno;
  }
  return code;
#endif
}

size_t taosReadFromCFile(void *buffer, size_t size, size_t count, FILE *stream) {
  if (buffer == NULL || stream == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return 0;
  }
  STUB_RAND_IO_ERR(terrno)
  return fread(buffer, size, count, stream);
}

#if 0
size_t taosWriteToCFile(const void *ptr, size_t size, size_t nitems, FILE *stream) {
  STUB_RAND_IO_ERR(terrno)
  return fwrite(ptr, size, nitems, stream);
}
#endif

int taosCloseCFile(FILE *f) { return fclose(f); }

int taosSetAutoDelFile(char *path) {
#ifdef WINDOWS
  bool succ = SetFileAttributes(path, FILE_ATTRIBUTE_TEMPORARY);
  if (succ) {
    return 0;
  } else {
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return terrno;
  }
#else
  if (-1 == unlink(path)) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
#endif
}

int64_t taosWritevFile(TdFilePtr pFile, const TaosIOVec *iov, int iovcnt) {
  if (pFile == NULL || iov == NULL || iovcnt <= 0) {
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockWrlock(&(pFile->rwlock));
#endif

#ifdef __linux__
  if (pFile->fd < 0) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  ssize_t written = writev(pFile->fd, iov, iovcnt);
  if (written < 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  return (int64_t)written;
#elif defined(WINDOWS)
  if (pFile == NULL || pFile->hFile == NULL) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  int64_t totalWritten = 0;
  for (int i = 0; i < iovcnt; ++i) {
    TaosIOVec *vec = &iov[i];
    if (vec->iov_len <= 0) continue;
    DWORD written;
    if (!WriteFile(pFile->hFile, vec->iov_base, vec->iov_len, &written, NULL)) {
      SET_ERRNO(GetLastError());
      terrno = TAOS_SYSTEM_WINAPI_ERROR(ERRNO);
      written = -1;
      break;
    }
    totalWritten += written;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  if (totalWritten < 0) {
    return -1;
  }
  return (int64_t)totalWritten;
#else
  if (pFile->fd < 0) {
#if FILE_WITH_LOCK
    (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
    terrno = TSDB_CODE_INVALID_PARA;
    return -1;
  }
  int64_t totalWritten = 0;
  for (int i = 0; i < iovcnt; ++i) {
    const struct iovec *vec = &iov[i];
    if (vec->iov_len <= 0) continue;
    ssize_t written = write(pFile->fd, vec->iov_base, vec->iov_len);
    if (written < 0) {
      if (ERRNO == EINTR || ERRNO == EAGAIN || ERRNO == EWOULDBLOCK) {
        continue;
      } else {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        totalWritten = -1;
        break;
      }
    }
    totalWritten += written;
  }
#if FILE_WITH_LOCK
  (void)taosThreadRwlockUnlock(&(pFile->rwlock));
#endif
  if (totalWritten < 0) {
    return -1;
  }
  return (int64_t)totalWritten;
#endif
}

// ============================================================================
// Encrypted File Operations Implementation
// ============================================================================

// ============================================================================
// Wide-char path file APIs
//
// Mirror the plain APIs but interpret the path as UTF-8 on Windows (via
// _wfopen / CreateFileW / DeleteFileW / MoveFileExW / _wstati64 / _waccess),
// so non-ASCII (e.g. CJK) file names round-trip correctly.  On POSIX the
// paths are already UTF-8 byte strings, so these delegate to the plain APIs.
// ============================================================================

#ifdef WINDOWS
static WCHAR *taosPathToWide(const char *path, WCHAR *wide, int32_t cap) {
  if (path == NULL || wide == NULL || cap <= 0) return NULL;
  if (MultiByteToWideChar(CP_UTF8, 0, path, -1, wide, cap) == 0) return NULL;
  return wide;
}

TdFilePtr taosOpenFileW(const char *path, int32_t tdFileOptions) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (taosFileRejectsStreamOptions(tdFileOptions, (tdFileOptions & TD_FILE_STREAM) != 0)) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (tdFileOptions & TD_FILE_PRIVATE) {
    terrno = TSDB_CODE_NOT_SUPPORTED_IN_WINDOWS;
    return NULL;
  }
  WCHAR wpath[MAX_PATH] = {0};
  if (taosPathToWide(path, wpath, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

  STUB_RAND_IO_ERR(NULL)
  FILE  *fp = NULL;
  HANDLE hFile = NULL;

  if (tdFileOptions & TD_FILE_STREAM) {
    char *mode = NULL;
    if (tdFileOptions & TD_FILE_APPEND) {
      mode = (tdFileOptions & TD_FILE_TEXT) ? "at+" : "ab+";
    } else if (tdFileOptions & TD_FILE_TRUNC) {
      mode = (tdFileOptions & TD_FILE_TEXT) ? "wt+" : "wb+";
    } else if ((tdFileOptions & TD_FILE_READ) && !(tdFileOptions & TD_FILE_WRITE)) {
      mode = (tdFileOptions & TD_FILE_TEXT) ? "rt" : "rb";
    } else {
      mode = (tdFileOptions & TD_FILE_TEXT) ? "rt+" : "rb+";
    }
    WCHAR wmode[16] = {0};
    MultiByteToWideChar(CP_ACP, 0, mode, -1, wmode, 16);
    fp = _wfopen(wpath, wmode);
    if (fp == NULL) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      return NULL;
    }
  } else {
    DWORD openMode = 0, access = 0, fileFlag = FILE_ATTRIBUTE_NORMAL, shareMode = FILE_SHARE_READ;
    openMode = OPEN_EXISTING;
    if (tdFileOptions & TD_FILE_EXCL) {
      openMode = CREATE_NEW;
    } else if ((tdFileOptions & TD_FILE_CREATE) && (tdFileOptions & TD_FILE_TRUNC)) {
      openMode = CREATE_ALWAYS;
      access |= GENERIC_WRITE;
    } else if (tdFileOptions & TD_FILE_CREATE) {
      openMode = OPEN_ALWAYS;
    } else if (tdFileOptions & TD_FILE_TRUNC) {
      openMode = TRUNCATE_EXISTING;
      access |= GENERIC_WRITE;
    }
    if (tdFileOptions & TD_FILE_APPEND) access |= FILE_APPEND_DATA;
    if (tdFileOptions & TD_FILE_WRITE) access |= GENERIC_WRITE;
    shareMode |= FILE_SHARE_WRITE;
    if (tdFileOptions & TD_FILE_SHARE_DELETE) shareMode |= FILE_SHARE_DELETE;
    access |= GENERIC_READ;
    if (tdFileOptions & TD_FILE_AUTO_DEL) fileFlag |= FILE_ATTRIBUTE_TEMPORARY;
    if (tdFileOptions & TD_FILE_WRITE_THROUGH) fileFlag |= FILE_FLAG_WRITE_THROUGH;
    hFile = CreateFileW(wpath, access, shareMode, NULL, openMode, fileFlag, NULL);
    if (hFile != INVALID_HANDLE_VALUE && (tdFileOptions & TD_FILE_APPEND) && (tdFileOptions & TD_FILE_WRITE)) {
      SetFilePointer(hFile, 0, NULL, FILE_END);
    }
    if (hFile == INVALID_HANDLE_VALUE) {
      DWORD dwError = GetLastError();
      terrno = TAOS_SYSTEM_WINAPI_ERROR(dwError);
      return NULL;
    }
  }

  TdFilePtr pFile = (TdFilePtr)taosMemoryCalloc(1, sizeof(TdFile));
  if (pFile == NULL) {
    if (hFile != NULL) CloseHandle(hFile);
    if (fp != NULL) (void)fclose(fp);
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }

#if FILE_WITH_LOCK
  int32_t lockCode = taosThreadRwlockInit(&(pFile->rwlock), NULL);
  if (lockCode != 0) {
    if (hFile != INVALID_HANDLE_VALUE && hFile != NULL) CloseHandle(hFile);
    if (fp != NULL) (void)fclose(fp);
    taosMemoryFree(pFile);
    terrno = lockCode;
    return NULL;
  }
#endif
  pFile->fp = fp;
  pFile->hFile = hFile;
  pFile->tdFileOptions = tdFileOptions;
  return pFile;
}

int32_t taosRemoveFileW(const char *path) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  WCHAR wpath[MAX_PATH] = {0};
  if (taosPathToWide(path, wpath, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  if (!DeleteFileW(wpath)) {
    DWORD dwError = GetLastError();
    ERRNO = dwError;
    terrno = TAOS_SYSTEM_WINAPI_ERROR(dwError);
    return terrno;
  }
  return 0;
}

static int32_t taosMovePathW(const char *oldName, const char *newName, DWORD flags) {
  if (oldName == NULL || newName == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  WCHAR wOld[MAX_PATH] = {0};
  WCHAR wNew[MAX_PATH] = {0};
  if (taosPathToWide(oldName, wOld, MAX_PATH) == NULL || taosPathToWide(newName, wNew, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  if (!MoveFileExW(wOld, wNew, flags)) {
    DWORD dwError = GetLastError();
    ERRNO = dwError;
    terrno = TAOS_SYSTEM_WINAPI_ERROR(dwError);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t taosRenameFileW(const char *oldName, const char *newName) {
  return taosMovePathW(oldName, newName, MOVEFILE_REPLACE_EXISTING);
}

int32_t taosRenameDirW(const char *oldName, const char *newName) {
  return taosMovePathW(oldName, newName, 0);
}

int32_t taosStatFileW(const char *path, int64_t *size, int64_t *mtime, int64_t *atime) {
  if (path == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  WCHAR wpath[MAX_PATH] = {0};
  if (taosPathToWide(path, wpath, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  struct _stati64 fileStat;
  if (_wstati64(wpath, &fileStat) == -1) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  if (size != NULL) *size = fileStat.st_size;
  if (mtime != NULL) *mtime = fileStat.st_mtime;
  if (atime != NULL) *atime = fileStat.st_atime;
  return 0;
}

int32_t taosGetFileModeW(const char *path, int32_t *mode) {
  OS_PARAM_CHECK(path);
  OS_PARAM_CHECK(mode);
  WCHAR wpath[MAX_PATH] = {0};
  if (taosPathToWide(path, wpath, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  struct _stati64 fileStat = {0};
  int32_t code = _wstati64(wpath, &fileStat);
  return taosFinishFileMode(code,
                            (int32_t)(fileStat.st_mode & (_S_IREAD | _S_IWRITE | _S_IEXEC)), mode);
}

bool taosCheckAccessFileW(const char *pathname, int32_t tdFileAccessOptions) {
  if (pathname == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return false;
  }
  int flags = 0;
  if (tdFileAccessOptions & TD_FILE_ACCESS_EXIST_OK) flags |= F_OK;
  if (tdFileAccessOptions & TD_FILE_ACCESS_READ_OK) flags |= R_OK;
  if (tdFileAccessOptions & TD_FILE_ACCESS_WRITE_OK) flags |= W_OK;
  if (tdFileAccessOptions & TD_FILE_ACCESS_EXEC_OK) flags |= X_OK;
  WCHAR wpath[MAX_PATH] = {0};
  if (taosPathToWide(pathname, wpath, MAX_PATH) == NULL) return false;
  return _waccess(wpath, flags) == 0;
}

bool taosCheckExistFileW(const char *pathname) {
  return taosCheckAccessFileW(pathname, TD_FILE_ACCESS_EXIST_OK);
}
#endif
