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
#define ALLOW_FORBID_FUNC

#include "os.h"
#include "osInt.h"

#ifdef WINDOWS

#include <windows.h>
#include <aclapi.h>

typedef struct TdDirEntry {
  WIN32_FIND_DATA findFileData;
} TdDirEntry;

typedef struct TdDir {
  TdDirEntry dirEntry;
  HANDLE     hFind;
} TdDir;

enum {
  WRDE_NOSPACE = 1, /* Ran out of memory.  */
  WRDE_BADCHAR,     /* A metachar appears in the wrong place.  */
  WRDE_BADVAL,      /* Undefined var reference with WRDE_UNDEF.  */
  WRDE_CMDSUB,      /* Command substitution with WRDE_NOCMD.  */
  WRDE_SYNTAX       /* Shell syntax error.  */
};

int32_t wordexp(char *words, wordexp_t *pwordexp, int32_t flags) {
  pwordexp->we_offs = 0;
  pwordexp->we_wordc = 1;
  pwordexp->we_wordv[0] = pwordexp->wordPos;

  (void)memset(pwordexp->wordPos, 0, 1025);
  if (_fullpath(pwordexp->wordPos, words, 1024) == NULL) {
    pwordexp->we_wordv[0] = words;
    printf("failed to parse relative path:%s to abs path\n", words);
    return -1;
  }

  // printf("parse relative path:%s to abs path:%s\n", words, pwordexp->wordPos);
  return 0;
}

void wordfree(wordexp_t *pwordexp) {}

#elif defined(DARWIN)
#include <dlfcn.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <wordexp.h>

typedef struct dirent dirent;
typedef struct dirent TdDirEntry;

typedef struct TdDir {
  TdDirEntry    dirEntry;
  TdDirEntry    dirEntry1;
  TdDirEntryPtr dirEntryPtr;
  DIR          *pDir;
} TdDir;

#else

#include <dlfcn.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#ifndef TD_ASTRA
#include <wordexp.h>
#include <sys/syscall.h>
#endif

typedef struct dirent dirent;
typedef struct DIR    TdDir;
typedef struct dirent TdDirEntry;

#endif

#define TDDIRMAXLEN 1024
#define TAOS_DIR_TREE_MAX_DEPTH 10

int32_t taosRenameDirNoReplace(const char *source, const char *destination) {
  if (source == NULL || destination == NULL) return terrno = TSDB_CODE_INVALID_PARA;
#if defined(WINDOWS) || defined(TD_ASTRA)
  (void)source;
  (void)destination;
  return terrno = TSDB_CODE_OPS_NOT_SUPPORT;
#endif
#if defined(LINUX) && defined(SYS_renameat2)
  if (syscall(SYS_renameat2, AT_FDCWD, source, AT_FDCWD, destination, 1) != 0) {
    return terrno = TAOS_SYSTEM_ERROR(errno);
  }
  return 0;
#else
  (void)source;
  (void)destination;
  return terrno = TSDB_CODE_OPS_NOT_SUPPORT;
#endif
}

#ifdef WINDOWS
static bool taosDirEntryIsReparsePoint(TdDirEntryPtr pDirEntry) {
  if (pDirEntry == NULL) return false;
  return (pDirEntry->findFileData.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
}
#endif

// Remove all files and sub-directories under *dirname*, but keep the directory
// itself.  Nothing happens (no error) if the directory does not exist.
void taosClearDir(const char *dirname) {
  TdDirPtr pDir = taosOpenDir(dirname);
  if (pDir == NULL) return;

  TdDirEntryPtr de = NULL;
  while ((de = taosReadDir(pDir)) != NULL) {
    if (strcmp(taosGetDirEntryName(de), ".") == 0 || strcmp(taosGetDirEntryName(de), "..") == 0) continue;

    char filename[1024] = {0};
    (void)snprintf(filename, sizeof(filename), "%s%s%s", dirname, TD_DIRSEP, taosGetDirEntryName(de));
    if (taosDirEntryIsDir(de)) {
      taosRemoveDir(filename);
#ifdef WINDOWS
    } else if (taosDirEntryIsReparsePoint(de)) {
      // Remove junction/symlink directory without following it
      TAOS_UNUSED(RemoveDirectoryA(filename));
#endif
    } else {
      TAOS_UNUSED(taosRemoveFile(filename));
      // printf("file:%s is removed\n", filename);
    }
  }

  TAOS_UNUSED(taosCloseDir(&pDir));
  return;
}

// Remove a directory and everything under it: clear the contents first, then
// remove the directory itself.
void taosRemoveDir(const char *dirname) {
  taosClearDir(dirname);
  TAOS_UNUSED(rmdir(dirname));

  // printf("dir:%s is removed\n", dirname);
  return;
}

bool taosDirExist(const char *dirname) {
  if (dirname == NULL || strlen(dirname) >= TDDIRMAXLEN) return false;
  return taosCheckExistFile(dirname);
}

static int32_t taosCopyDirPathWithoutTrailingSep(const char *path, char *name) {
  if (path == NULL || path[0] == 0 || strlen(path) >= PATH_MAX) return terrno = TSDB_CODE_INVALID_PARA;
  memcpy(name, path, strlen(path) + 1);
  size_t length = strlen(name);
  // O_NOFOLLOW / OPEN_REPARSE_POINT must apply to the final component, even with a trailing separator.
  while (length > 1 && (name[length - 1] == '/'
#ifdef WINDOWS
                        || name[length - 1] == '\\'
#endif
                        )) {
#ifdef WINDOWS
    if (length == 3 && name[1] == ':') break;
#endif
    name[--length] = 0;
  }
  return 0;
}

int32_t taosEnsurePrivateDir(const char *path) {
  const char *stage = NULL;
  return taosEnsurePrivateDirWithStage(path, &stage);
}

int32_t taosEnsurePrivateDirWithStage(const char *path, const char **stage) {
  if (stage == NULL) return terrno = TSDB_CODE_INVALID_PARA;
  *stage = "validate path";
  char    name[PATH_MAX];
  int32_t code = taosCopyDirPathWithoutTrailingSep(path, name);
  if (code != 0) return code;
#ifdef WINDOWS
  SPrivateFileSecurity security = {0};
  *stage = "initialize security descriptor";
  code = taosInitPrivateFileSecurity(&security);
  if (code != 0) return code;
  HANDLE handle = INVALID_HANDLE_VALUE;
  *stage = "create directory";
  if (!CreateDirectoryA(name, &security.attributes) && GetLastError() != ERROR_ALREADY_EXISTS) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  *stage = "open directory for security update";
  handle = CreateFileA(name, READ_CONTROL | WRITE_DAC, FILE_SHARE_READ | FILE_SHARE_WRITE, NULL, OPEN_EXISTING,
                       FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, NULL);
  if (handle == INVALID_HANDLE_VALUE) {
    code = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    goto _exit;
  }
  *stage = "validate directory type and owner";
  code = taosCheckPrivateFileHandle(handle, true, security.user->User.Sid);
  if (code != 0) goto _exit;
  *stage = "set protected directory ACL";
  DWORD error = SetSecurityInfo(handle, SE_FILE_OBJECT, DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                                NULL, NULL, security.acl, NULL);
  if (error != ERROR_SUCCESS) code = TAOS_SYSTEM_WINAPI_ERROR(error);
_exit:
  if (handle != INVALID_HANDLE_VALUE) CloseHandle(handle);
  taosFreePrivateFileSecurity(&security);
#else
  *stage = "create directory";
  if (mkdir(name, 0700) != 0 && ERRNO != EEXIST) return terrno = TAOS_SYSTEM_ERROR(ERRNO);
  *stage = "open directory without following links";
  int fd = open(name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) return terrno = TAOS_SYSTEM_ERROR(ERRNO);
  struct stat info = {0};
  *stage = "validate directory type and owner or set mode";
  if (fstat(fd, &info) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  } else if (!S_ISDIR(info.st_mode) || info.st_uid != geteuid()) {
    code = TAOS_SYSTEM_ERROR(EACCES);
  } else if (fchmod(fd, 0700) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  }
  if (close(fd) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(ERRNO);
#endif
  if (code != 0) terrno = code;
  return code;
}

#ifndef WINDOWS
static int32_t taosClearDirAt(int dirFd) {
  int iterFd = dup(dirFd);
  if (iterFd < 0) return TAOS_SYSTEM_ERROR(ERRNO);
  DIR *pDir = fdopendir(iterFd);
  if (pDir == NULL) {
    int32_t code = TAOS_SYSTEM_ERROR(ERRNO);
    (void)close(iterFd);
    return code;
  }
  int32_t        code = 0;
  struct dirent *pEntry = NULL;
  while ((pEntry = readdir(pDir)) != NULL) {
    const char *name = pEntry->d_name;
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;
    struct stat info = {0};
    int32_t     entryCode = 0;
    if (fstatat(dirFd, name, &info, AT_SYMLINK_NOFOLLOW) != 0) {
      entryCode = TAOS_SYSTEM_ERROR(ERRNO);
    } else if (S_ISDIR(info.st_mode)) {
      int childFd = openat(dirFd, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      if (childFd < 0) {
        entryCode = TAOS_SYSTEM_ERROR(ERRNO);
      } else {
        entryCode = taosClearDirAt(childFd);
        (void)close(childFd);
        if (entryCode == 0 && unlinkat(dirFd, name, AT_REMOVEDIR) != 0) entryCode = TAOS_SYSTEM_ERROR(ERRNO);
      }
    } else if (unlinkat(dirFd, name, 0) != 0) {
      entryCode = TAOS_SYSTEM_ERROR(ERRNO);
    }
    if (code == 0) code = entryCode;
  }
  (void)closedir(pDir);
  return code;
}
#endif

int32_t taosRemovePrivateDir(const char *path) {
  char    name[PATH_MAX];
  int32_t code = taosCopyDirPathWithoutTrailingSep(path, name);
  if (code != 0) return code;
#ifdef WINDOWS
  DWORD attributes = GetFileAttributesA(name);
  if (attributes == INVALID_FILE_ATTRIBUTES) return terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  if (!(attributes & FILE_ATTRIBUTE_DIRECTORY) || (attributes & FILE_ATTRIBUTE_REPARSE_POINT)) {
    return terrno = TAOS_SYSTEM_ERROR(EACCES);
  }
  taosRemoveDir(name);
  return 0;
#else
  int fd = open(name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) return terrno = TAOS_SYSTEM_ERROR(ERRNO);
  struct stat info = {0};
  if (fstat(fd, &info) != 0) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
  } else if (!S_ISDIR(info.st_mode) || info.st_uid != geteuid()) {
    code = TAOS_SYSTEM_ERROR(EACCES);
  } else {
    code = taosClearDirAt(fd);
  }
  (void)close(fd);
  if (code == 0 && rmdir(name) != 0) code = TAOS_SYSTEM_ERROR(ERRNO);
  if (code != 0) terrno = code;
  return code;
#endif
}

#if !defined(WINDOWS) && !defined(TD_ASTRA)
static int32_t taosCopyDirEntries(int sourceFd, int destinationFd, int32_t depth) {
  int32_t code = 0;
  int iterFd = dup(sourceFd);
  if (iterFd < 0) return TAOS_SYSTEM_ERROR(ERRNO);
  DIR *dir = fdopendir(iterFd);
  if (dir == NULL) {
    code = TAOS_SYSTEM_ERROR(ERRNO);
    close(iterFd);
    return code;
  }
  struct dirent *entry = NULL;
  while (true) {
    errno = 0;
    entry = readdir(dir);
    if (entry == NULL) {
      if (errno != 0) code = TAOS_SYSTEM_ERROR(errno);
      break;
    }
    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
    struct stat info = {0};
    if (fstatat(sourceFd, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) != 0) {
      code = TAOS_SYSTEM_ERROR(errno);
      break;
    }
    if (S_ISDIR(info.st_mode)) {
      if (depth >= TAOS_DIR_TREE_MAX_DEPTH) { code = TSDB_CODE_OUT_OF_RANGE; break; }
      int childSource = openat(sourceFd, entry->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      if (childSource < 0) { code = TAOS_SYSTEM_ERROR(errno); break; }
      if (mkdirat(destinationFd, entry->d_name, 0700) != 0) {
        code = TAOS_SYSTEM_ERROR(errno);
        close(childSource);
        break;
      }
      int childDestination = openat(destinationFd, entry->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      if (childDestination < 0) code = TAOS_SYSTEM_ERROR(errno);
      else {
        code = taosCopyDirEntries(childSource, childDestination, depth + 1);
        close(childDestination);
      }
      close(childSource);
    } else if (S_ISREG(info.st_mode)) {
      int input = openat(sourceFd, entry->d_name, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
      if (input < 0) { code = TAOS_SYSTEM_ERROR(errno); break; }
      struct stat opened = {0};
      if (fstat(input, &opened) != 0 || !S_ISREG(opened.st_mode)) {
        close(input);
        code = TSDB_CODE_INVALID_DATA_FMT;
        break;
      }
      int output = openat(destinationFd, entry->d_name, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
      if (output < 0) {
        code = TAOS_SYSTEM_ERROR(errno);
        close(input);
        break;
      }
      char buffer[65536];
      while (code == 0) {
        ssize_t count = read(input, buffer, sizeof(buffer));
        if (count < 0) { code = TAOS_SYSTEM_ERROR(errno); break; }
        if (count == 0) break;
        ssize_t offset = 0;
        while (offset < count) {
          ssize_t written = write(output, buffer + offset, count - offset);
          if (written < 0) { code = TAOS_SYSTEM_ERROR(errno); break; }
          if (written == 0) { code = TSDB_CODE_FAILED; break; }
          offset += written;
        }
      }
      if (output >= 0) {
        if (code == 0 && fsync(output) != 0) code = TAOS_SYSTEM_ERROR(errno);
        if (close(output) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(errno);
      }
      close(input);
    } else {
      code = TSDB_CODE_INVALID_DATA_FMT;
    }
    if (code != 0) break;
  }
  if (code == 0 && fsync(destinationFd) != 0) code = TAOS_SYSTEM_ERROR(errno);
  closedir(dir);
  return code;
}

static int taosOpenDirPathNoFollow(const char *path) {
  if (path == NULL || path[0] != '/' || strstr(path, "//") != NULL ||
      (strlen(path) > 1 && path[strlen(path) - 1] == '/')) {
    errno = EINVAL;
    return -1;
  }
  char copy[PATH_MAX];
  if (strlen(path) >= sizeof(copy)) { errno = ENAMETOOLONG; return -1; }
  strcpy(copy, path);
  int fd = open("/", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) return -1;
  char *save = NULL;
  for (char *part = strtok_r(copy, "/", &save); part != NULL; part = strtok_r(NULL, "/", &save)) {
    if (strcmp(part, ".") == 0 || strcmp(part, "..") == 0) { close(fd); errno = EINVAL; return -1; }
    int next = openat(fd, part, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    int saved = errno;
    close(fd);
    if (next < 0) { errno = saved; return -1; }
    fd = next;
  }
  return fd;
}

static int32_t taosFsyncDirTreeAt(int directory, int32_t depth) {
  int iterFd = dup(directory);
  if (iterFd < 0) return TAOS_SYSTEM_ERROR(errno);
  DIR *dir = fdopendir(iterFd);
  if (dir == NULL) {
    int32_t code = TAOS_SYSTEM_ERROR(errno);
    close(iterFd);
    return code;
  }
  int32_t code = 0;
  for (;;) {
    errno = 0;
    struct dirent *entry = readdir(dir);
    if (entry == NULL) {
      if (errno != 0) code = TAOS_SYSTEM_ERROR(errno);
      break;
    }
    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
    struct stat info = {0};
    if (fstatat(directory, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) != 0) {
      code = TAOS_SYSTEM_ERROR(errno);
      break;
    }
    int flags = O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK;
    if (S_ISDIR(info.st_mode)) {
      if (depth >= TAOS_DIR_TREE_MAX_DEPTH) { code = TSDB_CODE_OUT_OF_RANGE; break; }
      flags |= O_DIRECTORY;
    }
    else if (!S_ISREG(info.st_mode)) { code = TSDB_CODE_INVALID_DATA_FMT; break; }
    int child = openat(directory, entry->d_name, flags);
    if (child < 0) { code = TAOS_SYSTEM_ERROR(errno); break; }
    struct stat opened = {0};
    if (fstat(child, &opened) != 0) code = TAOS_SYSTEM_ERROR(errno);
    else if (S_ISDIR(info.st_mode) && S_ISDIR(opened.st_mode)) code = taosFsyncDirTreeAt(child, depth + 1);
    else if (S_ISREG(info.st_mode) && S_ISREG(opened.st_mode)) {
      if (fsync(child) != 0) code = TAOS_SYSTEM_ERROR(errno);
    } else code = TSDB_CODE_INVALID_DATA_FMT;
    if (close(child) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(errno);
    if (code != 0) break;
  }
  if (code == 0 && fsync(directory) != 0) code = TAOS_SYSTEM_ERROR(errno);
  if (closedir(dir) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(errno);
  return code;
}
#endif

int32_t taosFsyncDirTreeNoFollow(const char *path) {
  if (path == NULL) return terrno = TSDB_CODE_INVALID_PARA;
#if defined(WINDOWS) || defined(TD_ASTRA)
  return terrno = TSDB_CODE_OPS_NOT_SUPPORT;
#else
  int fd = taosOpenDirPathNoFollow(path);
  if (fd < 0) return TAOS_SYSTEM_ERROR(errno);
  int32_t code = taosFsyncDirTreeAt(fd, 0);
  if (close(fd) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(errno);
  return code;
#endif
}

int32_t taosCopyDirNoFollow(const char *source, const char *destination) {
  if (source == NULL || destination == NULL) return terrno = TSDB_CODE_INVALID_PARA;
#if defined(WINDOWS) || defined(TD_ASTRA)
  return terrno = TSDB_CODE_OPS_NOT_SUPPORT;
#else
  if (destination[0] != '/') return terrno = TSDB_CODE_INVALID_PARA;
  char parent[PATH_MAX];
  size_t length = strlen(destination);
  if (length == 0 || length >= sizeof(parent) || destination[length - 1] == '/' || strstr(destination, "//") != NULL) {
    return terrno = TSDB_CODE_INVALID_PARA;
  }
  strcpy(parent, destination);
  char *name = strrchr(parent, '/');
  if (name == NULL || name[1] == '\0') return TSDB_CODE_INVALID_PARA;
  char leaf[PATH_MAX];
  strcpy(leaf, name + 1);
  if (strcmp(leaf, ".") == 0 || strcmp(leaf, "..") == 0) return TSDB_CODE_INVALID_PARA;
  if (name == parent) name[1] = '\0'; else *name = '\0';
  int sourceFd = taosOpenDirPathNoFollow(source);
  if (sourceFd < 0) return TAOS_SYSTEM_ERROR(errno);
  int parentFd = taosOpenDirPathNoFollow(parent);
  if (parentFd < 0) { int32_t code = TAOS_SYSTEM_ERROR(errno); close(sourceFd); return code; }
  int32_t code = 0;
  if (mkdirat(parentFd, leaf, 0700) != 0) code = TAOS_SYSTEM_ERROR(errno);
  else {
    int destinationFd = openat(parentFd, leaf, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (destinationFd < 0) code = TAOS_SYSTEM_ERROR(errno);
    else {
      code = taosCopyDirEntries(sourceFd, destinationFd, 0);
      if (code != 0) (void)taosClearDirAt(destinationFd);
      close(destinationFd);
    }
    if (code == 0 && fsync(parentFd) != 0) code = TAOS_SYSTEM_ERROR(errno);
    if (code != 0) TAOS_UNUSED(unlinkat(parentFd, leaf, AT_REMOVEDIR));
  }
  close(parentFd);
  close(sourceFd);
  return code;
#endif
}

int32_t taosFsyncDirectory(const char *path) {
  if (path == NULL) return terrno = TSDB_CODE_INVALID_PARA;
#if defined(WINDOWS) || defined(TD_ASTRA)
  return terrno = TSDB_CODE_OPS_NOT_SUPPORT;
#else
  int fd = taosOpenDirPathNoFollow(path);
  if (fd < 0) return TAOS_SYSTEM_ERROR(errno);
  int32_t code = fsync(fd) == 0 ? 0 : TAOS_SYSTEM_ERROR(errno);
  if (close(fd) != 0 && code == 0) code = TAOS_SYSTEM_ERROR(errno);
  return code;
#endif
}

int32_t taosMkDirExclusive(const char *dirname) {
  if (dirname == NULL || dirname[0] == '\0') return terrno = TSDB_CODE_INVALID_PARA;
#ifdef WINDOWS
  int32_t code = _mkdir(dirname, 0700);
#else
  int32_t code = mkdir(dirname, 0700);
#endif
  if (code != 0) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
}

int32_t taosMkDir(const char *dirname) {
  if (taosDirExist(dirname)) return 0;
#ifdef WINDOWS
  int32_t code = _mkdir(dirname, 0755);
#elif defined(DARWIN)
  int32_t code = mkdir(dirname, 0777);
#else
  int32_t code = mkdir(dirname, 0755);
#endif
  if (-1 == code) {
    if (ERRNO == EEXIST) {
      return 0;
    } else {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      code = terrno;
    }
  }

  return code;
}

int32_t taosMulMkDir(const char *dirname) {
  if (dirname == NULL || strlen(dirname) >= TDDIRMAXLEN) return -1;
  char    temp[TDDIRMAXLEN];
  char   *pos = temp;
  int32_t code = 0;
#ifdef WINDOWS
  code = taosRealPath(dirname, temp, sizeof(temp));
  if (code != 0) {
    return code;
  }
  if (temp[1] == ':') pos += 3;
#else
  tstrncpy(temp, dirname, sizeof(temp));
#endif

  if (taosDirExist(temp)) return code;

  if (strncmp(temp, TD_DIRSEP, 1) == 0) {
    pos += 1;
  } else if (strncmp(temp, "." TD_DIRSEP, 2) == 0) {
    pos += 2;
  }

  for (; *pos != '\0'; pos++) {
    if (*pos == TD_DIRSEP[0]) {
      *pos = '\0';
#ifdef WINDOWS
      code = _mkdir(temp, 0755);
#elif defined(DARWIN)
      code = mkdir(temp, 0777);
#else
      code = mkdir(temp, 0755);
#endif
      if (code < 0 && ERRNO != EEXIST) {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return code;
      }
      *pos = TD_DIRSEP[0];
    }
  }

  if (*(pos - 1) != TD_DIRSEP[0]) {
#ifdef WINDOWS
    code = _mkdir(temp, 0755);
#elif defined(DARWIN)
    code = mkdir(dirname, 0777);
#else
    code = mkdir(temp, 0755);
#endif
    if (code < 0 && ERRNO != EEXIST) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      return code;
    }
  }

  return 0;
}

int32_t taosMulModeMkDir(const char *dirname, int32_t mode, bool checkAccess) {
  if (dirname == NULL || strlen(dirname) >= TDDIRMAXLEN) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  char    temp[TDDIRMAXLEN];
  char   *pos = temp;
  int32_t code = 0;
#ifdef WINDOWS
  code = taosRealPath(dirname, temp, sizeof(temp));
  if (code != 0) {
    return code;
  }
  if (temp[1] == ':') pos += 3;
#else
  tstrncpy(temp, dirname, sizeof(temp));
#endif

  if (taosDirExist(temp)) {
    if (checkAccess &&
        taosCheckAccessFile(temp, TD_FILE_ACCESS_EXIST_OK | TD_FILE_ACCESS_READ_OK | TD_FILE_ACCESS_WRITE_OK)) {
      return 0;
    }
#ifndef TD_ASTRA  // TD_ASTRA_TODO  IMPORTANT
    code = chmod(temp, mode);
    if (-1 == code) {
      struct stat statbuf = {0};
      code = stat(temp, &statbuf);
      if (code != 0 || (statbuf.st_mode & mode) != mode) {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return terrno;
      }
    }
#else
    return 0;
#endif
  }

  if (strncmp(temp, TD_DIRSEP, 1) == 0) {
    pos += 1;
  } else if (strncmp(temp, "." TD_DIRSEP, 2) == 0) {
    pos += 2;
  }

  for (; *pos != '\0'; pos++) {
    if (*pos == TD_DIRSEP[0]) {
      *pos = '\0';
#ifdef WINDOWS
      code = _mkdir(temp, mode);
#elif defined(DARWIN)
      code = mkdir(temp, 0777);
#else
      code = mkdir(temp, mode);
#endif
      if (code < 0 && ERRNO != EEXIST) {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return terrno;
      }
      *pos = TD_DIRSEP[0];
    }
  }

  if (*(pos - 1) != TD_DIRSEP[0]) {
#ifdef WINDOWS
    code = _mkdir(temp, mode);
#elif defined(DARWIN)
    code = mkdir(dirname, 0777);
#else
    code = mkdir(temp, mode);
#endif
    if (code < 0 && ERRNO != EEXIST) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      return terrno;
    }
  }

  if (code < 0 && ERRNO == EEXIST) {
    if (checkAccess &&
        taosCheckAccessFile(temp, TD_FILE_ACCESS_EXIST_OK | TD_FILE_ACCESS_READ_OK | TD_FILE_ACCESS_WRITE_OK)) {
      return 0;
    }
  }
#ifndef TD_ASTRA  // TD_ASTRA_TODO  IMPORTANT
  code = chmod(temp, mode);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
#else
  code = 0;
#endif
  return code;
}

void taosRemoveOldFiles(const char *dirname, int32_t keepDays) {
  TdDirPtr pDir = taosOpenDir(dirname);
  if (pDir == NULL) return;

  int64_t       sec = taosGetTimestampSec();
  TdDirEntryPtr de = NULL;

  while ((de = taosReadDir(pDir)) != NULL) {
    if (strcmp(taosGetDirEntryName(de), ".") == 0 || strcmp(taosGetDirEntryName(de), "..") == 0) continue;

    char filename[1024];
    (void)snprintf(filename, sizeof(filename), "%s%s%s", dirname, TD_DIRSEP, taosGetDirEntryName(de));
    if (taosDirEntryIsDir(de)) {
      continue;
    } else {
      int32_t len = (int32_t)strlen(filename);
      if (len > 3 && strcmp(filename + len - 3, ".gz") == 0) {
        len -= 3;
      } else {
        continue;
      }

      int64_t fileSec = 0;
      for (int32_t i = len - 1; i >= 0; i--) {
        if (filename[i] == '.') {
          fileSec = atoll(filename + i + 1);
          break;
        }
      }

      if (fileSec <= 100) continue;
      int32_t days = (int32_t)(TABS(sec - fileSec) / 86400 + 1);
      if (days > keepDays) {
        TAOS_UNUSED(taosRemoveFile(filename));
        // printf("file:%s is removed, days:%d keepDays:%d, sed:%" PRId64, filename, days, keepDays, fileSec);
      } else {
        // printf("file:%s won't be removed, days:%d keepDays:%d", filename, days, keepDays);
      }
    }
  }

  TAOS_UNUSED(taosCloseDir(&pDir));
  TAOS_UNUSED(rmdir(dirname));
}

int32_t taosExpandDir(const char *dirname, char *outname, int32_t maxlen) {
  OS_PARAM_CHECK(dirname);
  OS_PARAM_CHECK(outname);
  if (maxlen <= 0) return terrno = TSDB_CODE_INVALID_PARA;
  if (dirname[0] == 0) return 0;

#ifndef TD_ASTRA
  wordexp_t full_path = {0};
  int32_t   code = wordexp(dirname, &full_path, WRDE_NOCMD);
  switch (code) {
    case 0:
      break;
    case WRDE_NOSPACE:
      wordfree(&full_path);
      // FALL THROUGH
    default:
      return terrno = TSDB_CODE_INVALID_PARA;
  }

  if (full_path.we_wordv != NULL && full_path.we_wordv[0] != NULL) {
    if (strlen(full_path.we_wordv[0]) >= (size_t)maxlen) {
      wordfree(&full_path);
      return terrno = TSDB_CODE_INVALID_CFG_VALUE;
    }
    tstrncpy(outname, full_path.we_wordv[0], maxlen);
  }

  wordfree(&full_path);
#else // TD_ASTRA_TODO
  if (strlen(dirname) >= (size_t)maxlen) return terrno = TSDB_CODE_INVALID_CFG_VALUE;
  tstrncpy(outname, dirname, maxlen);
#endif
  return 0;
}

int32_t taosRealPath(char *dirname, char *realPath, int32_t maxlen) {
  OS_PARAM_CHECK(dirname);

#ifndef TD_ASTRA
  char tmp[TD_PATH_MAX + 1] = {0};
#ifdef WINDOWS
  if (_fullpath(tmp, dirname, maxlen) != NULL) {
#else
  if (realpath(dirname, tmp) != NULL) {
#endif
    if (strlen(tmp) < maxlen) {
      if (realPath == NULL) {
        tstrncpy(dirname, tmp, maxlen);
      } else {
        tstrncpy(realPath, tmp, maxlen);
      }
      return 0;
    } else {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return terrno;
    }
  } else {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
#else  // TD_ASTRA_TODO
  if (realPath) tstrncpy(realPath, dirname, maxlen);
  return 0;
#endif
}

bool taosIsDir(const char *dirname) {
  TdDirPtr pDir = taosOpenDir(dirname);
  if (pDir != NULL) {
    TAOS_SKIP_ERROR(taosCloseDir(&pDir));
    return true;
  }
  return false;
}

char *taosDirName(char *name) {
  if (name == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
#ifdef WINDOWS
  char Drive1[MAX_PATH], Dir1[MAX_PATH];
  _splitpath(name, Drive1, Dir1, NULL, NULL);
  size_t dirNameLen = strlen(Drive1) + strlen(Dir1);
  if (dirNameLen > 0) {
    if (name[dirNameLen - 1] == '/' || name[dirNameLen - 1] == '\\') {
      name[dirNameLen - 1] = 0;
    } else {
      name[dirNameLen] = 0;
    }
  } else {
    name[0] = 0;
  }
  return name;
#else
  char *end = strrchr(name, '/');
  if (end != NULL) {
    *end = '\0';
  } else {
    name[0] = 0;
  }
  return name;
#endif
}

char *taosDirEntryBaseName(char *name) {
  if (name == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
#ifdef WINDOWS
  char Filename1[MAX_PATH], Ext1[MAX_PATH];
  _splitpath(name, NULL, NULL, Filename1, Ext1);
  return name + (strlen(name) - strlen(Filename1) - strlen(Ext1));
#else
  if ((name[0] == '/' && name[1] == '\0')) return name;
  char *pPoint = strrchr(name, '/');
  if (pPoint != NULL) {
    if (*(pPoint + 1) == '\0') {
      *pPoint = '\0';
      return taosDirEntryBaseName(name);
    }
    return pPoint + 1;
  }
  return name;
#endif
}

TdDirPtr taosOpenDir(const char *dirname) {
  if (dirname == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }

#ifdef WINDOWS
  char   szFind[MAX_PATH];  // Search pattern.
  HANDLE hFind;

  TdDirPtr pDir = taosMemoryMalloc(sizeof(TdDir));
  if (pDir == NULL) {
    return NULL;
  }

  snprintf(szFind, sizeof(szFind), "%s%s", dirname, "\\*.*");  // Use a wildcard to find all files and directories.

  pDir->hFind = FindFirstFile(szFind, &(pDir->dirEntry.findFileData));
  if (INVALID_HANDLE_VALUE == pDir->hFind) {
    taosMemoryFree(pDir);
    DWORD errorCode = GetLastError();
    terrno = TAOS_SYSTEM_WINAPI_ERROR(errorCode);
    return NULL;
  }
  return pDir;
#elif defined(DARWIN)
  DIR *pDir = opendir(dirname);
  if (pDir == NULL) return NULL;
  TdDirPtr dirPtr = (TdDirPtr)taosMemoryMalloc(sizeof(TdDir));
  if (dirPtr == NULL) {
    (void)closedir(pDir);
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return NULL;
  }
  dirPtr->dirEntryPtr = (TdDirEntryPtr) & (dirPtr->dirEntry1);
  dirPtr->pDir = pDir;
  return dirPtr;
#else
  TdDirPtr ptr = (TdDirPtr)opendir(dirname);
  if (NULL == ptr) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return ptr;
#endif
}

TdDirEntryPtr taosReadDir(TdDirPtr pDir) {
  if (pDir == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
#ifdef WINDOWS
  if (!FindNextFile(pDir->hFind, &(pDir->dirEntry.findFileData))) {
    return NULL;
  }
  return (TdDirEntryPtr) & (pDir->dirEntry.findFileData);
#elif defined(DARWIN)
  if (readdir_r(pDir->pDir, (dirent *)&(pDir->dirEntry), (dirent **)&(pDir->dirEntryPtr)) == 0) {
    return pDir->dirEntryPtr;
  } else {
    return NULL;
  }
#else
  SET_ERRNO(0);
  terrno = 0;
  TdDirEntryPtr p = (TdDirEntryPtr)readdir((DIR *)pDir);
  if (NULL == p && ERRNO) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }
  return p;
#endif
}

bool taosDirEntryIsDir(TdDirEntryPtr pDirEntry) {
  if (pDirEntry == NULL) {
    return false;
  }
#ifdef WINDOWS
  if (pDirEntry->findFileData.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) {
    return false;
  }
  return (pDirEntry->findFileData.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
#elif defined(TD_ASTRA)  // TD_ASTRA_TODO
  return ((dirent *)pDirEntry)->d_mode == 1;  // DIRECTORY_ENTRY;
#else
  return (((dirent *)pDirEntry)->d_type & DT_DIR) != 0;
#endif
}

bool taosDirEntryIsRegular(TdDirEntryPtr pDirEntry) {
  if (pDirEntry == NULL) {
    return false;
  }
#ifdef WINDOWS
  return (pDirEntry->findFileData.dwFileAttributes &
          (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY)) == 0;
#elif defined(TD_ASTRA)  // TD_ASTRA_TODO
  // the entry type is not reported, so the caller has to inspect the opened file instead
  return true;
#else
  // False when the file system reports that the entry is not a regular file - a directory, symbolic link,
  // FIFO, device or socket. A file system that does not report the entry type leaves d_type at DT_UNKNOWN
  // for every entry, in which case this returns true for all of them and the caller has to rely on opening
  // without following links to reject anything that is not a plain file.
  switch (((dirent *)pDirEntry)->d_type) {
    case DT_DIR:
    case DT_LNK:
    case DT_FIFO:
    case DT_CHR:
    case DT_BLK:
    case DT_SOCK:
      return false;
    default:
      return true;
  }
#endif
}

bool taosDirEntryIsKnownRegular(TdDirEntryPtr entry) {
  if (entry == NULL) return false;
#if defined(WINDOWS)
  return taosDirEntryIsRegular(entry);
#elif defined(TD_ASTRA)
  return false;
#else
  return ((dirent *)entry)->d_type == DT_REG;
#endif
}

char *taosGetDirEntryName(TdDirEntryPtr pDirEntry) {
  if (pDirEntry == NULL) {
    return NULL;
  }
#ifdef WINDOWS
  return pDirEntry->findFileData.cFileName;
#else
  return ((dirent *)pDirEntry)->d_name;
#endif
}

int32_t taosCloseDir(TdDirPtr *ppDir) {
  int32_t code = 0;
  if (ppDir == NULL || *ppDir == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
#ifdef WINDOWS
  if (!FindClose((*ppDir)->hFind)) {
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return terrno;
  }
  taosMemoryFree(*ppDir);
  *ppDir = NULL;
  return 0;
#elif defined(DARWIN)
  code = closedir((*ppDir)->pDir);
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  taosMemoryFree(*ppDir);
  *ppDir = NULL;
  return 0;
#else
  code = closedir((DIR *)*ppDir);
  *ppDir = NULL;
  if (-1 == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
#endif
}

void taosGetCwd(char *buf, int32_t len) {
#if !defined(WINDOWS)
  char *unused __attribute__((unused));
  unused = getcwd(buf, len - 1);
#else
  // Resolve the process working directory so that callers such as taosdump
  // can build "<cwd>/restore.log". GetCurrentDirectoryA() writes nothing when
  // the buffer is too small -- it returns the required length instead -- so a
  // large len return cannot be treated as a filled buffer.
  DWORD n = GetCurrentDirectoryA((DWORD)len, buf);
  if (n == 0) {
    buf[0] = '\0';
    return;
  }
  if (n >= (DWORD)len) {
    char *full = (char *)taosMemoryMalloc(n + 1);
    if (full == NULL) {
      buf[0] = '\0';
      return;
    }
    DWORD m = GetCurrentDirectoryA(n + 1, full);
    if (m == 0 || m > n) {
      buf[0] = '\0';
    } else {
      // Truncation is preferable to returning uninitialised bytes; the result is
      // always NUL-terminated.
      snprintf(buf, (size_t)len, "%s", full);
    }
    taosMemoryFree(full);
  }
#endif
}

int32_t taosAppPath(char *path, int32_t maxLen) {
  int32_t ret = 0;

#ifdef WINDOWS
  ret = GetModuleFileName(NULL, path, maxLen - 1);
#elif defined(DARWIN)
  ret = _NSGetExecutablePath(path, &maxLen) ;
#else
  ret = readlink("/proc/self/exe", path, maxLen - 1);
#endif

  if (ret >= 0) {
    ret = (taosDirName(path) == NULL) ? -1 : 0;
  }

  return ret;
}

static bool taosIsRegularCompanionFile(const char *path) {
#ifdef WINDOWS
  DWORD attributes = GetFileAttributesA(path);
  if (attributes == INVALID_FILE_ATTRIBUTES) return false;
  return (attributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) == 0;
#else
  struct stat info = {0};
  if (lstat(path, &info) != 0) return false;
  return S_ISREG(info.st_mode);
#endif
}

int32_t taosLocateCompanionExec(const char *name, char *path, int32_t size) {
  if (name == NULL || name[0] == 0 || strchr(name, '/') != NULL || strchr(name, '\\') != NULL || path == NULL ||
      size <= 0) {
    return terrno = TSDB_CODE_INVALID_PARA;
  }
#ifdef WINDOWS
  const char *suffix = ".exe";
  const char *fixedDirs[] = {"C:\\TDengine"};
#else
  const char *suffix = "";
  const char *fixedDirs[] = {"/usr/bin", "/usr/local/taos/bin"};
#endif
  char        appDir[PATH_MAX] = {0};
  const char *dirs[1 + sizeof(fixedDirs) / sizeof(fixedDirs[0])] = {0};
  int32_t     numOfDirs = 0;
  if (taosAppPath(appDir, sizeof(appDir)) == 0 && appDir[0] != 0) {
    dirs[numOfDirs++] = appDir;
  }
  for (int32_t i = 0; i < sizeof(fixedDirs) / sizeof(fixedDirs[0]); ++i) {
    dirs[numOfDirs++] = fixedDirs[i];
  }
  for (int32_t i = 0; i < numOfDirs; ++i) {
    int32_t len = snprintf(path, size, "%s" TD_DIRSEP "%s%s", dirs[i], name, suffix);
    if (len > 0 && len < size && taosIsRegularCompanionFile(path)) {
      return 0;
    }
  }
  path[0] = 0;
  return terrno = TAOS_SYSTEM_ERROR(ENOENT);
}

int32_t taosGetDirSize(const char *path, int64_t *size) {
  int32_t code = 0;
  char    fullPath[PATH_MAX + 100] = {0};

  TdDirPtr pDir = taosOpenDir(path);
  if (pDir == NULL) {
    return code = terrno;
  }

  int64_t       totalSize = 0;
  TdDirEntryPtr de = NULL;
  while ((de = taosReadDir(pDir)) != NULL) {
    char *name = taosGetDirEntryName(de);
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) {
      continue;
    }
    (void)snprintf(fullPath, sizeof(fullPath), "%s%s%s", path, TD_DIRSEP, name);

    int64_t subSize = 0;
    if (taosIsDir(fullPath)) {
      code = taosGetDirSize(fullPath, &subSize);
    } else {
      code = taosStatFile(fullPath, &subSize, NULL, NULL);
    }

    if (code != 0) goto _OVER;
    
    totalSize += subSize;
    fullPath[0] = 0;
  }

_OVER:
  *size = totalSize;
  TAOS_UNUSED(taosCloseDir(&pDir));
  return code;
}

// ============================================================================
// Wide-char path directory APIs
//
// Mirror the plain APIs but interpret the path as UTF-8 on Windows (via
// FindFirstFileW / FindNextFileW / _wmkdir / RemoveDirectoryW), converting
// entry names back to UTF-8, so non-ASCII (e.g. CJK) names round-trip
// correctly.  On POSIX the paths are already UTF-8 byte strings, so these
// delegate to the plain APIs.
// ============================================================================

#ifdef WINDOWS
typedef struct TdDirWEntry {
  WIN32_FIND_DATAW findFileData;   // MUST stay first (pointer identity with TdDirWEntry)
  char             utf8Name[TDDIRMAXLEN * 3];
} TdDirWEntry;

typedef struct TdDirW {
  TdDirWEntry entry;
  HANDLE      hFind;
} TdDirW;

static WCHAR *taosPathToWide(const char *path, WCHAR *wide, int32_t cap) {
  if (path == NULL || wide == NULL || cap <= 0) return NULL;
  if (MultiByteToWideChar(CP_UTF8, 0, path, -1, wide, cap) == 0) return NULL;
  return wide;
}

TdDirWPtr taosOpenDirW(const char *dirname) {
  if (dirname == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  char  szFind[MAX_PATH];
  WCHAR wFind[MAX_PATH] = {0};
  snprintf(szFind, sizeof(szFind), "%s%s", dirname, "\\*.*");
  if (taosPathToWide(szFind, wFind, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  TdDirWPtr pDir = (TdDirWPtr)taosMemoryMalloc(sizeof(TdDirW));
  if (pDir == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }
  pDir->hFind = FindFirstFileW(wFind, &(pDir->entry.findFileData));
  if (INVALID_HANDLE_VALUE == pDir->hFind) {
    DWORD errorCode = GetLastError();
    taosMemoryFree(pDir);
    terrno = TAOS_SYSTEM_WINAPI_ERROR(errorCode);
    return NULL;
  }
  return pDir;
}

TdDirWEntryPtr taosReadDirW(TdDirWPtr pDir) {
  if (pDir == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  if (!FindNextFileW(pDir->hFind, &(pDir->entry.findFileData))) {
    return NULL;
  }
  return (TdDirWEntryPtr)&(pDir->entry);
}

bool taosDirEntryIsDirW(TdDirWEntryPtr pDirEntry) {
  if (pDirEntry == NULL) return false;
  if (pDirEntry->findFileData.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) {
    return false;
  }
  return (pDirEntry->findFileData.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
}

bool taosDirEntryIsRegularW(TdDirWEntryPtr pDirEntry) {
  if (pDirEntry == NULL) {
    return false;
  }
  return (pDirEntry->findFileData.dwFileAttributes &
          (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY)) == 0;
}

char *taosGetDirEntryNameW(TdDirWEntryPtr pDirEntry) {
  if (pDirEntry == NULL) return NULL;
  WideCharToMultiByte(CP_UTF8, 0, pDirEntry->findFileData.cFileName, -1, pDirEntry->utf8Name,
                      sizeof(pDirEntry->utf8Name), NULL, NULL);
  return pDirEntry->utf8Name;
}

int32_t taosCloseDirW(TdDirWPtr *ppDir) {
  int32_t code = 0;
  if (ppDir == NULL || *ppDir == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  if (!FindClose((*ppDir)->hFind)) {
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return terrno;
  }
  taosMemoryFree(*ppDir);
  *ppDir = NULL;
  return code;
}

int32_t taosMkDirW(const char *dirname) {
  if (taosDirExistW(dirname)) return 0;
  WCHAR wdir[MAX_PATH] = {0};
  if (taosPathToWide(dirname, wdir, MAX_PATH) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }
  if (_wmkdir(wdir) == -1) {
    if (ERRNO == EEXIST) return 0;
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return 0;
}

int32_t taosMulMkDirW(const char *dirname) {
  if (dirname == NULL || strlen(dirname) >= TDDIRMAXLEN) return -1;
  if (taosDirExistW(dirname)) return 0;

  // Resolve the path to wide characters before calling _wfullpath: the ANSI
  // _fullpath interprets the buffer using the process code page, which mangles
  // UTF-8 CJK names on systems whose ACP is not UTF-8 (e.g. GBK/936).
  WCHAR wdir[TDDIRMAXLEN] = {0};
  if (taosPathToWide(dirname, wdir, TDDIRMAXLEN) == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return terrno;
  }

  WCHAR wfull[TDDIRMAXLEN] = {0};
  if (_wfullpath(wfull, wdir, TDDIRMAXLEN) == NULL) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }

  WCHAR *pos = wfull;
  if (wfull[0] == L'\\' && wfull[1] == L'\\') {
    // UNC path, either "\\\\server\\share\\dir" or the long-path form
    // "\\\\?\\C:\\dir".  The server/share (or device) prefix cannot be created by
    // _wmkdir, and truncating in front of the first separator would call
    // _wmkdir(L"") - an empty name that always fails - so the whole call used
    // to give up on any UNC path.  Walk past the prefix and only create the
    // components below it.
    int32_t separatorsNeeded = (wfull[2] == L'?' || wfull[2] == L'.') ? 1 : 2;
    int32_t separators = 0;
    pos = wfull + 2;
    for (; *pos != L'\0'; pos++) {
      if (*pos == L'\\' || *pos == L'/') {
        if (++separators == separatorsNeeded) {
          pos++;
          break;
        }
      }
    }
    if (*pos == L'\0') return 0;  // nothing below the share to create
  } else if (wfull[1] == L':') {
    pos += 3;  // skip the "C:\" drive prefix
  }

  for (; *pos != L'\0'; pos++) {
    if (*pos == L'\\' || *pos == L'/') {
      WCHAR saved = *pos;
      *pos = L'\0';
      if (_wmkdir(wfull) != 0 && ERRNO != EEXIST) {
        *pos = saved;
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return terrno;
      }
      *pos = saved;
    }
  }

  if (*(pos - 1) != L'\\' && *(pos - 1) != L'/') {
    if (_wmkdir(wfull) != 0 && ERRNO != EEXIST) {
      terrno = TAOS_SYSTEM_ERROR(ERRNO);
      return terrno;
    }
  }

  return 0;
}

void taosRemoveDirW(const char *dirname) {
  taosClearDirW(dirname);
  WCHAR wdir[MAX_PATH] = {0};
  if (taosPathToWide(dirname, wdir, MAX_PATH) == NULL) return;
  TAOS_UNUSED(RemoveDirectoryW(wdir));
}

void taosClearDirW(const char *dirname) {
  TdDirWPtr pDir = taosOpenDirW(dirname);
  if (pDir == NULL) return;

  TdDirWEntryPtr de = NULL;
  while ((de = taosReadDirW(pDir)) != NULL) {
    char *name = taosGetDirEntryNameW(de);
    if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;

    char filename[1024] = {0};
    (void)snprintf(filename, sizeof(filename), "%s%s%s", dirname, TD_DIRSEP, name);
    if (taosDirEntryIsDirW(de)) {
      taosRemoveDirW(filename);
    } else if (de->findFileData.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) {
      // Remove junction/symlink directory without following it.
      WCHAR wfilename[MAX_PATH] = {0};
      if (taosPathToWide(filename, wfilename, MAX_PATH) != NULL) {
        TAOS_UNUSED(RemoveDirectoryW(wfilename));
      }
    } else {
      TAOS_UNUSED(taosRemoveFileW(filename));
    }
  }

  TAOS_UNUSED(taosCloseDirW(&pDir));
}

bool taosDirExistW(const char *dirname) {
  if (dirname == NULL || strlen(dirname) >= TDDIRMAXLEN) return false;
  return taosCheckExistFileW(dirname);
}
#endif
