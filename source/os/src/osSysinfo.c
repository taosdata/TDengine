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

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#define _DEFAULT_SOURCE
#include "os.h"
#include "taoserror.h"
#include "cus_name.h"


#define PROCESS_ITEM 12
#define UUIDLEN37 37


typedef struct {
  uint64_t user;
  uint64_t nice;
  uint64_t system;
  uint64_t idle;
  uint64_t wa;
  uint64_t hi;
  uint64_t si;
  uint64_t st;
  uint64_t guest;
  uint64_t guest_nice;
} SysCpuInfo;

typedef struct {
  uint64_t utime;   // user time
  uint64_t stime;   // kernel time
  uint64_t cutime;  // all user time
  uint64_t cstime;  // all dead time
} ProcCpuInfo;

#ifdef WINDOWS

/*
 * windows implementation
 */

#if (_WIN64)
#include <iphlpapi.h>
#include <mswsock.h>
#include <psapi.h>
#include <stdio.h>
#include <windows.h>
#include <ws2tcpip.h>
#pragma comment(lib, "Mswsock.lib ")
#endif

#include <objbase.h>
#include <signal.h>
#include <stdlib.h>

#pragma warning(push)
#pragma warning(disable : 4091)
#include <DbgHelp.h>
#pragma warning(pop)

// Write a single stack frame line to hFile.
// dbghelp functions are available via the statically-linked dbghelp.lib.
static void taosWinWriteOneFrame(HANDLE hFile, HANDLE hProcess, DWORD64 pc, DWORD idx) {
  char         symBuf[sizeof(SYMBOL_INFO) + MAX_SYM_NAME];
  PSYMBOL_INFO pSym = (PSYMBOL_INFO)symBuf;
  pSym->SizeOfStruct = sizeof(SYMBOL_INFO);
  pSym->MaxNameLen   = MAX_SYM_NAME;

  DWORD64 symDisp = 0;
  char   *symName = (char *)"<unknown>";
  if (SymFromAddr(hProcess, pc, &symDisp, pSym)) {
    symName = pSym->Name;
  }

  IMAGEHLP_LINE64 li = {0};
  li.SizeOfStruct     = sizeof(IMAGEHLP_LINE64);
  DWORD lineDisp      = 0;

  char line[4096];
  int  n;
  if (SymGetLineFromAddr64(hProcess, pc, &lineDisp, &li)) {
    n = _snprintf_s(line, sizeof(line), _TRUNCATE, "#%-3lu 0x%016I64X  %s  (%s:%lu)\r\n",
                    (unsigned long)idx, pc, symName, li.FileName, (unsigned long)li.LineNumber);
  } else {
    n = _snprintf_s(line, sizeof(line), _TRUNCATE, "#%-3lu 0x%016I64X  %s\r\n",
                    (unsigned long)idx, pc, symName);
  }
  DWORD w = 0;
  if (n > 0) (void)WriteFile(hFile, line, (DWORD)n, &w, NULL);
}

// Walk the call stack from the exception context and write each frame to hFile.
static void taosWinWriteStackTrace(HANDLE hFile, PEXCEPTION_POINTERS ep) {
  HANDLE  hProcess = GetCurrentProcess();
  HANDLE  hThread  = GetCurrentThread();
  CONTEXT ctx      = *ep->ContextRecord; /* copy: StackWalk64 modifies it */

  SymSetOptions(SYMOPT_UNDNAME | SYMOPT_DEFERRED_LOADS | SYMOPT_LOAD_LINES);
  SymInitialize(hProcess, NULL, TRUE);

  STACKFRAME64 sf   = {0};
  DWORD        mach;
#if defined(_M_X64)
  mach                = IMAGE_FILE_MACHINE_AMD64;
  sf.AddrPC.Offset    = ctx.Rip; sf.AddrPC.Mode    = AddrModeFlat;
  sf.AddrFrame.Offset = ctx.Rbp; sf.AddrFrame.Mode = AddrModeFlat;
  sf.AddrStack.Offset = ctx.Rsp; sf.AddrStack.Mode = AddrModeFlat;
#elif defined(_M_IX86)
  mach                = IMAGE_FILE_MACHINE_I386;
  sf.AddrPC.Offset    = ctx.Eip; sf.AddrPC.Mode    = AddrModeFlat;
  sf.AddrFrame.Offset = ctx.Ebp; sf.AddrFrame.Mode = AddrModeFlat;
  sf.AddrStack.Offset = ctx.Esp; sf.AddrStack.Mode = AddrModeFlat;
#elif defined(_M_ARM64)
  mach                = IMAGE_FILE_MACHINE_ARM64;
  sf.AddrPC.Offset    = ctx.Pc; sf.AddrPC.Mode    = AddrModeFlat;
  sf.AddrFrame.Offset = ctx.Fp; sf.AddrFrame.Mode = AddrModeFlat;
  sf.AddrStack.Offset = ctx.Sp; sf.AddrStack.Mode = AddrModeFlat;
#else
  SymCleanup(hProcess);
  return; /* unsupported architecture */
#endif

  static const char hdr[] = "=== Stack Trace ===\r\n";
  DWORD w = 0;
  (void)WriteFile(hFile, hdr, (DWORD)(sizeof(hdr) - 1), &w, NULL);

  for (DWORD i = 0; i < 128; i++) {
    if (!StackWalk64(mach, hProcess, hThread, &sf, (PVOID)&ctx,
                     NULL, SymFunctionTableAccess64, SymGetModuleBase64, NULL))
      break;
    if (sf.AddrPC.Offset == 0) break;
    taosWinWriteOneFrame(hFile, hProcess, sf.AddrPC.Offset, i);
  }
  SymCleanup(hProcess);
}

// Split the running executable's full path into a directory (with trailing
// backslash) and a base file name with its extension stripped, e.g.
// "C:\TDengine\taosdump.exe" -> dir="C:\TDengine\", name="taosdump". This
// mechanism is shared by every TDengine binary (taosd, taosdump, taos, ...),
// so the dump/log file name must reflect the actual crashing process instead
// of being hardcoded. Falls back to "taosd" only if the module path cannot
// be resolved at all, so a dump/log is still produced.
static void taosWinGetExeDirAndName(TdWchar* dir, size_t dirCap, TdWchar* name, size_t nameCap) {
  TdWchar exePath[MAX_PATH];
  DWORD   len = GetModuleFileNameW(NULL, exePath, MAX_PATH);

  DWORD dirEnd = len;
  while (dirEnd > 0 && exePath[dirEnd - 1] != L'\\') dirEnd--;

  DWORD dirCopyLen = dirEnd < (DWORD)(dirCap - 1) ? dirEnd : (DWORD)(dirCap - 1);
  wmemcpy(dir, exePath, dirCopyLen);
  dir[dirCopyLen] = L'\0';

  DWORD nameEnd = len;
  for (DWORD i = len; i > dirEnd; i--) {
    if (exePath[i - 1] == L'.') {
      nameEnd = i - 1;
      break;
    }
  }
  DWORD nameLen     = (len > dirEnd && nameEnd > dirEnd) ? (nameEnd - dirEnd) : 0;
  DWORD nameCopyLen = nameLen < (DWORD)(nameCap - 1) ? nameLen : (DWORD)(nameCap - 1);
  if (nameCopyLen > 0) {
    wmemcpy(name, exePath + dirEnd, nameCopyLen);
    name[nameCopyLen] = L'\0';
  } else {
    wcsncpy_s(name, nameCap, L"taosd", _TRUNCATE);
  }
}

LONG WINAPI FlCrashDump(PEXCEPTION_POINTERS ep) {
  // Only handle fatal exceptions, let others pass through for vectored handler
  DWORD code = ep->ExceptionRecord->ExceptionCode;

  // Skip non-fatal exceptions (like breakpoints during debugging)
  if (code == EXCEPTION_BREAKPOINT || code == EXCEPTION_SINGLE_STEP) {
    return EXCEPTION_CONTINUE_SEARCH;
  }
  
  typedef BOOL(WINAPI * FxMiniDumpWriteDump)(IN HANDLE hProcess, IN DWORD ProcessId, IN HANDLE hFile,
                                             IN MINIDUMP_TYPE                           DumpType,
                                             IN CONST PMINIDUMP_EXCEPTION_INFORMATION   ExceptionParam,
                                             IN CONST PMINIDUMP_USER_STREAM_INFORMATION UserStreamParam,
                                             IN CONST PMINIDUMP_CALLBACK_INFORMATION    CallbackParam);

  // -- 1. load dbghelp ------------------------------------------------------
  HMODULE dll = LoadLibraryA("dbghelp.dll");
  if (dll == NULL) return EXCEPTION_CONTINUE_SEARCH;
  FxMiniDumpWriteDump mdwd = (FxMiniDumpWriteDump)(GetProcAddress(dll, "MiniDumpWriteDump"));
  if (mdwd == NULL) {
    FreeLibrary(dll);
    return EXCEPTION_CONTINUE_SEARCH;
  }

  // -- 2. build timestamped file paths next to the running executable -------
  //      Keeping dumps beside the exe makes them easy to find.
  SYSTEMTIME st;
  GetLocalTime(&st);

  TdWchar exeDir[MAX_PATH];
  TdWchar exeName[MAX_PATH];
  taosWinGetExeDirAndName(exeDir, MAX_PATH, exeName, MAX_PATH);

  TdWchar dmpPath[MAX_PATH];
  TdWchar logPath[MAX_PATH];
  _snwprintf_s(dmpPath, MAX_PATH, _TRUNCATE,
               L"%s%s_%04d%02d%02d_%02d%02d%02d.dmp",
               exeDir, exeName, st.wYear, st.wMonth, st.wDay,
               st.wHour, st.wMinute, st.wSecond);
  _snwprintf_s(logPath, MAX_PATH, _TRUNCATE,
               L"%s%s_%04d%02d%02d_%02d%02d%02d_stack.log",
               exeDir, exeName, st.wYear, st.wMonth, st.wDay,
               st.wHour, st.wMinute, st.wSecond);

  // -- 3. write MiniDump with comprehensive type -----------------------------
  HANDLE dmpFile = CreateFileW(dmpPath, GENERIC_WRITE, 0, NULL,
                               CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
  if (dmpFile != INVALID_HANDLE_VALUE) {
    MINIDUMP_EXCEPTION_INFORMATION mei;
    mei.ThreadId          = GetCurrentThreadId();
    mei.ExceptionPointers = ep;
    mei.ClientPointers    = FALSE;

    MINIDUMP_TYPE dumpType = (MINIDUMP_TYPE)(
        MiniDumpWithDataSegs                    |  /* global/static variables     */
        MiniDumpWithProcessThreadData           |  /* all thread stacks + locals  */
        MiniDumpWithHandleData                  |  /* open handles                */
        MiniDumpWithIndirectlyReferencedMemory  |  /* memory pointed-to by locals */
        MiniDumpWithThreadInfo                  |  /* thread times, start addr    */
        MiniDumpWithFullMemoryInfo);               /* all VMAs (flags/state)      */
    // Keep process/thread data and indirectly referenced memory enabled
    // to capture more complete diagnostic information in the minidump

    (*mdwd)(GetCurrentProcess(), GetCurrentProcessId(), dmpFile,
            dumpType, &mei, NULL, NULL);
    CloseHandle(dmpFile);
  }

  // -- 4. write stack trace text log (usable without PDB on developer side) --
  HANDLE logFile = CreateFileW(logPath, GENERIC_WRITE, 0, NULL,
                               CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
  if (logFile != INVALID_HANDLE_VALUE) {
    char  hdr[512];
    DWORD w = 0;
    int   n = _snprintf_s(hdr, sizeof(hdr), _TRUNCATE,
                          "ExceptionCode:    0x%08lX\r\n"
                          "ExceptionAddress: 0x%016I64X\r\n"
                          "ThreadId:         %lu\r\n"
                          "\r\n",
                          ep->ExceptionRecord->ExceptionCode,
                          (DWORD64)(ULONG_PTR)ep->ExceptionRecord->ExceptionAddress,
                          (unsigned long)GetCurrentThreadId());
    if (n > 0) (void)WriteFile(logFile, hdr, (DWORD)n, &w, NULL);
    taosWinWriteStackTrace(logFile, ep);
    CloseHandle(logFile);
  }

  FreeLibrary(dll);

  // Return EXCEPTION_CONTINUE_SEARCH so that Windows Error Reporting (WER /
  // WerFault.exe) can write an out-of-process dump as a fallback.  WerFault
  // runs in a separate process and is therefore immune to stack/heap corruption
  // in this process  -  it will still produce a valid dump even when
  // MiniDumpWriteDump above failed (e.g. due to stack overflow or heap
  // corruption that zeroed out our stack frame).
  // Configure the WER dump directory via (per crashing executable name, e.g.
  // taosd.exe / taosdump.exe / taos.exe):
  //   HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting\LocalDumps\<exe name>
  //     DumpFolder  REG_EXPAND_SZ  <path>
  //     DumpType    REG_DWORD      2        (full user-mode dump)
  //     DumpCount   REG_DWORD      10
  return EXCEPTION_CONTINUE_SEARCH;
}

// Vectored Exception Handler - called BEFORE SEH, can catch heap corruption
static LONG WINAPI FlVectoredExceptionHandler(PEXCEPTION_POINTERS ep) {
  DWORD code = ep->ExceptionRecord->ExceptionCode;

  // Only handle critical exceptions that would terminate the process
  // These exceptions may bypass SetUnhandledExceptionFilter in some cases
  if (code == 0xC0000374 ||  // STATUS_HEAP_CORRUPTION
      code == 0xC0000409 ||  // STATUS_STACK_BUFFER_OVERRUN (fast-fail)
      code == 0xC00000FD) {  // STATUS_STACK_OVERFLOW
    // Call FlCrashDump directly for these special exceptions
    (void)FlCrashDump(ep);
  }

  // Let other exceptions pass to normal SEH handling
  return EXCEPTION_CONTINUE_SEARCH;
}

// Helper function to generate dump without exception context (for CRT handlers)
static void FlCrashDumpNoException(const char* reason) {
  typedef BOOL(WINAPI * FxMiniDumpWriteDump)(IN HANDLE hProcess, IN DWORD ProcessId, IN HANDLE hFile,
                                             IN MINIDUMP_TYPE                           DumpType,
                                             IN CONST PMINIDUMP_EXCEPTION_INFORMATION   ExceptionParam,
                                             IN CONST PMINIDUMP_USER_STREAM_INFORMATION UserStreamParam,
                                             IN CONST PMINIDUMP_CALLBACK_INFORMATION    CallbackParam);

  HMODULE dll = LoadLibraryA("dbghelp.dll");
  if (dll == NULL) return;
  FxMiniDumpWriteDump mdwd = (FxMiniDumpWriteDump)(GetProcAddress(dll, "MiniDumpWriteDump"));
  if (mdwd == NULL) {
    FreeLibrary(dll);
    return;
  }

  SYSTEMTIME st;
  GetLocalTime(&st);

  TdWchar exeDir[MAX_PATH];
  TdWchar exeName[MAX_PATH];
  taosWinGetExeDirAndName(exeDir, MAX_PATH, exeName, MAX_PATH);

  TdWchar dmpPath[MAX_PATH];
  _snwprintf_s(dmpPath, MAX_PATH, _TRUNCATE,
               L"%s%s_%04d%02d%02d_%02d%02d%02d.dmp",
               exeDir, exeName, st.wYear, st.wMonth, st.wDay,
               st.wHour, st.wMinute, st.wSecond);

  HANDLE dmpFile = CreateFileW(dmpPath, GENERIC_WRITE, 0, NULL,
                               CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
  if (dmpFile != INVALID_HANDLE_VALUE) {
    MINIDUMP_TYPE dumpType = (MINIDUMP_TYPE)(
        MiniDumpWithDataSegs | MiniDumpWithProcessThreadData |
        MiniDumpWithHandleData | MiniDumpWithThreadInfo | MiniDumpWithFullMemoryInfo);
    (*mdwd)(GetCurrentProcess(), GetCurrentProcessId(), dmpFile,
            dumpType, NULL, NULL, NULL);  // No exception info
    CloseHandle(dmpFile);
  }

  // Write reason to log file
  TdWchar logPath[MAX_PATH];
  _snwprintf_s(logPath, MAX_PATH, _TRUNCATE,
               L"%s%s_%04d%02d%02d_%02d%02d%02d_stack.log",
               exeDir, exeName, st.wYear, st.wMonth, st.wDay,
               st.wHour, st.wMinute, st.wSecond);
  HANDLE logFile = CreateFileW(logPath, GENERIC_WRITE, 0, NULL,
                               CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
  if (logFile != INVALID_HANDLE_VALUE) {
    char msg[512];
    int n = _snprintf_s(msg, sizeof(msg), _TRUNCATE,
                        "CRT/Runtime Error: %s\r\nThreadId: %lu\r\n",
                        reason, (unsigned long)GetCurrentThreadId());
    DWORD w = 0;
    if (n > 0) WriteFile(logFile, msg, (DWORD)n, &w, NULL);
    CloseHandle(logFile);
  }

  FreeLibrary(dll);
}

// CRT invalid parameter handler
static void FlInvalidParameterHandler(const TdWchar* expression, const TdWchar* function,
                                       const TdWchar* file, unsigned int line, size_t reserved) {
  (void)expression; (void)function; (void)file; (void)line; (void)reserved;
  FlCrashDumpNoException("Invalid parameter detected in CRT function");
  _exit(3);
}

// CRT pure virtual call handler
static void FlPureCallHandler(void) {
  FlCrashDumpNoException("Pure virtual function call");
  _exit(3);
}

// abort() handler - called when abort() is invoked
static void FlAbortHandler(int sig) {
  (void)sig;
  FlCrashDumpNoException("abort() called");
  _exit(3);
}

#elif defined(_TD_DARWIN_64)

#include <errno.h>
#include <libproc.h>
#include <sys/sysctl.h>
#include <SystemConfiguration/SCDynamicStoreCopySpecific.h>
#include <CoreFoundation/CFString.h>
#include <stdio.h>

#else

#include <argp.h>
#ifndef TD_ASTRA
#include <linux/sysctl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#endif
#include <sys/utsname.h>
#include <unistd.h>

static pid_t tsProcId;
static const char *tsSysNetFile = "/proc/net/dev";
static const char *tsSysCpuFile = "/proc/stat";
static const char *tsCpuPeriodFile = "/sys/fs/cgroup/cpu/cpu.cfs_period_us";
static const char *tsCpuQuotaFile = "/sys/fs/cgroup/cpu/cpu.cfs_quota_us";
static char  tsProcCpuFile[25] = {0};
static char  tsProcMemFile[25] = {0};
static char  tsProcIOFile[25] = {0};

// cgroup v2 paths
static const char *tsCgroupV2CpuMaxFile = "/sys/fs/cgroup/cpu.max";
static const char *tsCgroupV2MemMaxFile = "/sys/fs/cgroup/memory.max";
static const char *tsCgroupV2MemCurFile = "/sys/fs/cgroup/memory.current";
static const char *tsCgroupV2MemStatFile = "/sys/fs/cgroup/memory.stat";
static const char *tsCgroupV2CpuStatFile = "/sys/fs/cgroup/cpu.stat";

// cgroup v1 memory paths
static const char *tsCgroupV1MemLimitFile = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
static const char *tsCgroupV1MemUsageFile = "/sys/fs/cgroup/memory/memory.usage_in_bytes";
static const char *tsCgroupV1MemStatFile = "/sys/fs/cgroup/memory/memory.stat";
static const char *tsCgroupV1CpuAcctFile = "/sys/fs/cgroup/cpuacct/cpuacct.usage";

// Returns: 2 for cgroup v2, 1 for cgroup v1, 0 for no cgroup
static int32_t taosDetectCgroupVersion() {
  static volatile int32_t cgroupVersion = -1;

  int32_t ver = atomic_load_32(&cgroupVersion);
  if (ver >= 0) return ver;

  if (taosCheckExistFile("/sys/fs/cgroup/cgroup.controllers")) {
    ver = 2;
  } else if (taosCheckExistFile(tsCpuQuotaFile) || taosCheckExistFile(tsCgroupV1MemLimitFile)) {
    ver = 1;
  } else {
    ver = 0;
  }

  (void)atomic_val_compare_exchange_32(&cgroupVersion, -1, ver);
  return ver;
}

// Read a single int64 value from a cgroup file. Returns 0 on success.
static int32_t taosReadCgroupInt64(const char *path, int64_t *value) {
  if (path == NULL || value == NULL) return -1;
  TdFilePtr pFile = taosOpenFile(path, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) return -1;

  char line[64] = {0};
  if (taosGetsFile(pFile, sizeof(line), line) <= 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return -1;
  }
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  // "max" means no limit
  if (strncmp(line, "max", 3) == 0) {
    *value = INT64_MAX;
    return 0;
  }

  char *endPtr = NULL;
  int64_t v = taosStr2Int64(line, &endPtr, 10);
  if (endPtr == line) return -1;
  *value = v;
  return 0;
}

static void taosGetProcIOnfos() {
  tsPageSizeKB = sysconf(_SC_PAGESIZE) / 1024;
  tsOpenMax = sysconf(_SC_OPEN_MAX);
  tsStreamMax = TMAX(sysconf(_SC_STREAM_MAX), 0);
#ifndef TD_ASTRA
  tsProcId = (pid_t)syscall(SYS_gettid);

  (void)snprintf(tsProcMemFile, sizeof(tsProcMemFile), "/proc/%d/status", tsProcId);
  (void)snprintf(tsProcCpuFile, sizeof(tsProcCpuFile), "/proc/%d/stat", tsProcId);
  (void)snprintf(tsProcIOFile, sizeof(tsProcIOFile), "/proc/%d/io", tsProcId);
#endif
}
#endif

static int32_t taosGetSysCpuInfo(SysCpuInfo *cpuInfo) {
  int32_t code = 0;
#ifdef WINDOWS
  FILETIME pre_idleTime = {0};
  FILETIME pre_kernelTime = {0};
  FILETIME pre_userTime = {0};
  FILETIME idleTime;
  FILETIME kernelTime;
  FILETIME userTime;
  bool     res = GetSystemTimes(&idleTime, &kernelTime, &userTime);
  if (res) {
    cpuInfo->idle = CompareFileTime(&pre_idleTime, &idleTime);
    cpuInfo->system = CompareFileTime(&pre_kernelTime, &kernelTime);
    cpuInfo->user = CompareFileTime(&pre_userTime, &userTime);
    cpuInfo->nice = 0;
  }
#elif defined(DARWIN) || defined(TD_ASTRA)
  cpuInfo->idle = 0;
  cpuInfo->system = 0;
  cpuInfo->user = 0;
  cpuInfo->nice = 0;
#else
  TdFilePtr pFile = taosOpenFile(tsSysCpuFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  char    line[1024];
  ssize_t bytes = taosGetsFile(pFile, sizeof(line), line);
  if (bytes < 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return terrno;
  }

  char cpu[10] = {0};
  code = sscanf(line,
         "%s %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64
         " %" PRIu64,
         cpu, &cpuInfo->user, &cpuInfo->nice, &cpuInfo->system, &cpuInfo->idle, &cpuInfo->wa, &cpuInfo->hi,
         &cpuInfo->si, &cpuInfo->st, &cpuInfo->guest, &cpuInfo->guest_nice);
  if (EOF == code) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return terrno;
  }
  
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
#endif

  return 0;
}

static int32_t taosGetProcCpuInfo(ProcCpuInfo *cpuInfo) {
  int32_t code = 0;

#ifdef WINDOWS
  FILETIME pre_krnlTm = {0};
  FILETIME pre_usrTm = {0};
  FILETIME creatTm, exitTm, krnlTm, usrTm;

  if (GetThreadTimes(GetCurrentThread(), &creatTm, &exitTm, &krnlTm, &usrTm)) {
    cpuInfo->stime = CompareFileTime(&pre_krnlTm, &krnlTm);
    cpuInfo->utime = CompareFileTime(&pre_usrTm, &usrTm);
    cpuInfo->cutime = 0;
    cpuInfo->cstime = 0;
  }
#elif defined(DARWIN) || defined(TD_ASTRA)
  cpuInfo->stime = 0;
  cpuInfo->utime = 0;
  cpuInfo->cutime = 0;
  cpuInfo->cstime = 0;
#else
  TdFilePtr pFile = taosOpenFile(tsProcCpuFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  char    line[1024] = {0};
  ssize_t bytes = taosGetsFile(pFile, sizeof(line), line);
  if (bytes < 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return code;
  }

  for (int i = 0, blank = 0; line[i] != 0; ++i) {
    if (line[i] == ' ') blank++;
    if (blank == PROCESS_ITEM) {
      code = sscanf(line + i + 1, "%" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64, &cpuInfo->utime, &cpuInfo->stime,
             &cpuInfo->cutime, &cpuInfo->cstime);
      if (EOF == code) {
        terrno = TAOS_SYSTEM_ERROR(ERRNO);
        return terrno;
      }
             
      break;
    }
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
#endif

  return 0;
}

bool taosCheckSystemIsLittleEnd() {
  union check {
    int16_t i;
    char    ch[2];
  } c;
  c.i = 1;
  return c.ch[0] == 1;
}

void taosGetSystemInfo() {
#ifdef WINDOWS
  TAOS_SKIP_ERROR(taosGetCpuCores(&tsNumOfCores, false));
  TAOS_SKIP_ERROR(taosGetTotalMemory(&tsTotalMemoryKB));
  TAOS_SKIP_ERROR(taosGetCpuUsage(NULL, NULL));
#elif defined(_TD_DARWIN_64)
  long physical_pages = sysconf(_SC_PHYS_PAGES);
  long page_size = sysconf(_SC_PAGESIZE);
  tsTotalMemoryKB = physical_pages * page_size / 1024;
  tsPageSizeKB = page_size / 1024;
  tsNumOfCores = sysconf(_SC_NPROCESSORS_ONLN);
#elif defined(TD_ASTRA)
  taosGetProcIOnfos();
  TAOS_SKIP_ERROR(taosGetCpuCores(&tsNumOfCores, false));
  TAOS_SKIP_ERROR(taosGetTotalMemory(&tsTotalMemoryKB));
  TAOS_SKIP_ERROR(taosGetCpuUsage(NULL, NULL));
#else
  taosGetProcIOnfos();
  TAOS_SKIP_ERROR(taosGetCpuCores(&tsNumOfCores, false)); 
  TAOS_SKIP_ERROR(taosGetTotalMemory(&tsTotalMemoryKB));
  TAOS_SKIP_ERROR(taosGetCpuUsage(NULL, NULL));
  TAOS_SKIP_ERROR(taosGetCpuInstructions(&tsSSE42Supported, &tsAVXSupported, &tsAVX2Supported, &tsFMASupported, &tsAVX512Supported));
#endif
}

int32_t taosGetEmail(char *email, int32_t maxLen) {
  OS_PARAM_CHECK(email);
#ifdef WINDOWS
  return 0;
#elif defined(_TD_DARWIN_64)
#ifdef CUS_PROMPT
  const char *filepath = "/usr/local/"CUS_PROMPT"/email";
#else
  const char *filepath = "/usr/local/taos/email";
#endif  // CUS_PROMPT

  TdFilePtr pFile = taosOpenFile(filepath, TD_FILE_READ);
  if (pFile == NULL) return false;

  if (taosReadFile(pFile, (void *)email, maxLen) < 0) {
    taosCloseFile(&pFile);
    return terrno;
  }

  taosCloseFile(&pFile);
  return 0;
#else
#ifdef CUS_PROMPT
  const char *filepath = "/usr/local/"CUS_PROMPT"/email";
#else
  const char *filepath = "/usr/local/taos/email";
#endif  // CUS_PROMPT

  TdFilePtr pFile = taosOpenFile(filepath, TD_FILE_READ);
  if (pFile == NULL) return terrno;

  if (taosReadFile(pFile, (void *)email, maxLen) < 0) {
    int32_t code = terrno;
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return code;
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  
  return 0;
#endif
}

#ifdef WINDOWS
bool getWinVersionReleaseName(char *releaseName, int32_t maxLen) {
  if(releaseName == NULL) return false;
  TCHAR          szFileName[MAX_PATH];
  DWORD             dwHandle;
  DWORD             dwLen;
  LPVOID            lpData;
  UINT              uLen;
  VS_FIXEDFILEINFO *pFileInfo;

  int ret = GetWindowsDirectory(szFileName, MAX_PATH);
  if (ret == 0) {
    return false;
  }
  wsprintf(szFileName, L"%s%s", szFileName, L"\\explorer.exe");
  dwLen = GetFileVersionInfoSize(szFileName, &dwHandle);
  if (dwLen == 0) {
    return false;
  }

  lpData = malloc(dwLen);
  if (lpData == NULL) return false;
  if (!GetFileVersionInfo(szFileName, dwHandle, dwLen, lpData)) {
    free(lpData);
    return false;
  }

  if (!VerQueryValue(lpData, L"\\", (LPVOID *)&pFileInfo, &uLen)) {
    free(lpData);
    return false;
  }

  snprintf(releaseName, maxLen, "Windows %d.%d", HIWORD(pFileInfo->dwProductVersionMS),
           LOWORD(pFileInfo->dwProductVersionMS));
  free(lpData);
  return true;
}
#endif

int32_t taosGetOsReleaseName(char *releaseName, char* sName, char* ver, int32_t maxLen) {
  OS_PARAM_CHECK(releaseName);
#ifdef WINDOWS
  if (!getWinVersionReleaseName(releaseName, maxLen)) {
    snprintf(releaseName, maxLen, "Windows");
  }
  if(sName) snprintf(sName, maxLen, "Windows");
  return 0;
#elif defined(_TD_DARWIN_64)
  char osversion[32];
  size_t osversion_len = sizeof(osversion) - 1;
  int osversion_name[] = { CTL_KERN, KERN_OSRELEASE };

  if(sName) snprintf(sName, maxLen, "macOS");
  if (sysctl(osversion_name, 2, osversion, &osversion_len, NULL, 0) == -1) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  }

  uint32_t major, minor;
  if (sscanf(osversion, "%u.%u", &major, &minor) == EOF) {
      return TAOS_SYSTEM_ERROR(ERRNO);
  }
  if (major >= 20) {
      major -= 9; // macOS 11 and newer
      snprintf(releaseName, maxLen, "macOS %u.%u", major, minor);
  } else {
      major -= 4; // macOS 10.1.1 and newer
      snprintf(releaseName, maxLen, "macOS 10.%d.%d", major, minor);
  }

  return 0;
#elif defined(TD_ASTRA) // TD_ASTRA_TODO
  if(sName) snprintf(sName, maxLen, "Astra");
  snprintf(releaseName, maxLen, "Astra");
  return 0;
#else
  char    line[1024];
  char   *dest = NULL;
  size_t  size = 0;
  int32_t code = 0;
  int32_t cnt = 0;

  TdFilePtr pFile = taosOpenFile("/etc/os-release", TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  while ((size = taosGetsFile(pFile, sizeof(line), line)) > 0) {
    line[size - 1] = '\0';
    if (strncmp(line, "NAME", 4) == 0) {
      dest = sName;
    } else if (strncmp(line, "PRETTY_NAME", 11) == 0) {
      dest = releaseName;
      code = 0;
    } else if (strncmp(line, "VERSION_ID", 10) == 0) {
      dest = ver;
    } else {
      continue;
    }
    if (!dest) continue;
    const char *eq = strchr(line, '=');
    if (eq == NULL) continue;  // malformed line, no '='
    const char *p = eq + 1;
    if (*p == '"' && size >= 2) {
      p++;
      line[size - 2] = 0;
    }
    tstrncpy(dest, p, maxLen);

    if (++cnt >= 3) break;
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  return code;
#endif
}

int32_t taosGetCpuInfo(char *cpuModel, int32_t maxLen, float *numOfCores) {
  OS_PARAM_CHECK(cpuModel);
  OS_PARAM_CHECK(numOfCores);
#ifdef WINDOWS
  char  value[100];
  DWORD bufferSize = sizeof(value);
  LSTATUS ret = RegGetValue(HKEY_LOCAL_MACHINE, "HARDWARE\\DESCRIPTION\\System\\CentralProcessor\\0", "ProcessorNameString",
              RRF_RT_ANY, NULL, (PVOID)&value, &bufferSize);
  if (ret != ERROR_SUCCESS) {
    return TAOS_SYSTEM_ERROR(ret);
  }
  tstrncpy(cpuModel, value, maxLen);
  SYSTEM_INFO si;
  memset(&si, 0, sizeof(SYSTEM_INFO));
  GetSystemInfo(&si);
  *numOfCores = si.dwNumberOfProcessors;
  return 0;
#elif defined(_TD_DARWIN_64)
  char    buf[16];
  int32_t done = 0;
  int32_t code = -1;

  TdCmdPtr pCmd = taosOpenCmd("sysctl -n machdep.cpu.brand_string");
  if (pCmd == NULL) return code;
  if (taosGetsCmd(pCmd, maxLen, cpuModel) > 0) {
    code = 0;
    done |= 1;
  }
  int endPos = strlen(cpuModel)-1;
  if (cpuModel[endPos] == '\n') {
    cpuModel[endPos] = '\0';
  }
  taosCloseCmd(&pCmd);

  pCmd = taosOpenCmd("sysctl -n machdep.cpu.core_count");
  if (pCmd == NULL) return code;
  memset(buf, 0, sizeof(buf));
  if (taosGetsCmd(pCmd, sizeof(buf) - 1, buf) > 0) {
    code = 0;
    done |= 2;
    *numOfCores = taosStr2Float(buf, NULL);
  }
  taosCloseCmd(&pCmd);

  return code;
#elif defined(TD_ASTRA) // TD_ASTRA_TODO
  tstrncpy(cpuModel, "ft_2000_4", maxLen);
  TAOS_SKIP_ERROR(taosGetCpuCores(numOfCores, false));
  return 0;
#else
  char    line[1024] = {0};
  size_t  size = 0;
  int32_t done = 0;
  int32_t code = 0;
  float   coreCount = 0;

  TdFilePtr pFile = taosOpenFile("/proc/cpuinfo", TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) return terrno;

  while (done != 3 && (size = taosGetsFile(pFile, sizeof(line), line)) > 0) {
    line[size - 1] = '\0';
    if (((done & 1) == 0) && strncmp(line, "model name", 10) == 0) {
      const char *v = strchr(line, ':') + 2;
      tstrncpy(cpuModel, v, maxLen);
      code = 0;
      done |= 1;
    } else if (((done & 2) == 0) && strncmp(line, "cpu cores", 9) == 0) {
      const char *v = strchr(line, ':') + 2;
      *numOfCores = taosStr2Float(v, NULL);
      done |= 2;
    }
    if (strncmp(line, "processor", 9) == 0) coreCount += 1;
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  if (code != 0 && (done & 1) == 0) {
    TdFilePtr pFile1 = taosOpenFile("/proc/device-tree/model", TD_FILE_READ | TD_FILE_STREAM);
    if (pFile1 != NULL) {
      ssize_t bytes = taosGetsFile(pFile1, maxLen, cpuModel);
      TAOS_SKIP_ERROR(taosCloseFile(&pFile));
      if (bytes > 0) {
        code = 0;
        done |= 1;
      }
    }
  }

  if (code != 0 && (done & 1) == 0) {
    TdCmdPtr pCmd = taosOpenCmd("uname -a");
    if (pCmd == NULL) {
      return terrno;
    }
    if (taosGetsCmd(pCmd, maxLen, cpuModel) > 0) {
      code = 0;
      done |= 1;
    }
    taosCloseCmd(&pCmd);
  }

  if ((done & 2) == 0) {
    *numOfCores = coreCount;
    done |= 2;
  }

  return code;
#endif
}

#if !defined(WINDOWS) && !defined(_TD_DARWIN_64) && !defined(TD_ASTRA)
// Try cgroup v2 cpu.max: format "$MAX $PERIOD" or "max $PERIOD"
static int32_t taosCntrGetCpuCoresV2(float *numOfCores) {
  TdFilePtr pFile = taosOpenFile(tsCgroupV2CpuMaxFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) return -1;

  char line[64] = {0};
  if (taosGetsFile(pFile, sizeof(line), line) <= 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return -1;
  }
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  // "max" means no CPU limit
  if (strncmp(line, "max", 3) == 0) {
    return -1;
  }

  int64_t quota = 0, period = 0;
  if (sscanf(line, "%" PRId64 " %" PRId64, &quota, &period) != 2 || period <= 0 || quota <= 0) {
    return -1;
  }

  double quotaCores = (double)quota / (double)period;
  double sysCores = (double)sysconf(_SC_NPROCESSORS_ONLN);
  *numOfCores = (float)((quotaCores < sysCores && quotaCores > 0) ? quotaCores : sysCores);
  return (*numOfCores > 0) ? 0 : -1;
}

// Try cgroup v1 cpu.cfs_quota_us / cpu.cfs_period_us
static int32_t taosCntrGetCpuCoresV1(float *numOfCores) {
  TdFilePtr pFile = NULL;
  if (!(pFile = taosOpenFile(tsCpuQuotaFile, TD_FILE_READ | TD_FILE_STREAM))) {
    return -1;
  }
  char qline[32] = {0};
  if (taosGetsFile(pFile, sizeof(qline), qline) <= 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return -1;
  }
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  int64_t quota = taosStr2Int64(qline, NULL, 10);
  if (quota < 0) {
    return -1;
  }

  if (!(pFile = taosOpenFile(tsCpuPeriodFile, TD_FILE_READ | TD_FILE_STREAM))) {
    return -1;
  }
  char pline[32] = {0};
  if (taosGetsFile(pFile, sizeof(pline), pline) <= 0) {
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return -1;
  }
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  int64_t period = taosStr2Int64(pline, NULL, 10);
  if (period <= 0) return -1;

  double quotaCores = (double)quota / (double)period;
  double sysCores = (double)sysconf(_SC_NPROCESSORS_ONLN);
  *numOfCores = (float)((quotaCores < sysCores && quotaCores > 0) ? quotaCores : sysCores);
  return (*numOfCores > 0) ? 0 : -1;
}
#endif  // !WINDOWS && !_TD_DARWIN_64 && !TD_ASTRA

// Returns the container's CPU quota if successful, otherwise returns the physical CPU cores
static int32_t taosCntrGetCpuCores(float *numOfCores) {
#ifdef WINDOWS
  return TSDB_CODE_UNSUPPORT_OS;
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  return TSDB_CODE_UNSUPPORT_OS;
#else
  int32_t cgroupVer = taosDetectCgroupVersion();

  if (cgroupVer == 2 && taosCntrGetCpuCoresV2(numOfCores) == 0) {
    return 0;
  }
  if (cgroupVer >= 1 && taosCntrGetCpuCoresV1(numOfCores) == 0) {
    return 0;
  }

  *numOfCores = sysconf(_SC_NPROCESSORS_ONLN);
  if(*numOfCores <= 0) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  }
  return 0;
#endif
}

int32_t taosGetCpuCores(float *numOfCores, bool physical) {
  OS_PARAM_CHECK(numOfCores);
#ifdef WINDOWS
  SYSTEM_INFO info;
  GetSystemInfo(&info);
  *numOfCores = info.dwNumberOfProcessors;
  return  0;
#elif defined(_TD_DARWIN_64)
  *numOfCores = sysconf(_SC_NPROCESSORS_ONLN);
  if(*numOfCores <= 0) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  }
  return 0;
#elif defined(TD_ASTRA) // TD_ASTRA_TODO
  *numOfCores = 4;
  return 0;
#else
  if (physical) {
    *numOfCores = sysconf(_SC_NPROCESSORS_ONLN);
    if(*numOfCores <= 0) {
      return TAOS_SYSTEM_ERROR(ERRNO);
    }
  } else {
    int code= taosCntrGetCpuCores(numOfCores);
    if(code != 0) {
      return code;
    }
  }
  return 0;
#endif
}

#if !defined(WINDOWS) && !defined(_TD_DARWIN_64) && !defined(TD_ASTRA)
// Read cgroup CPU usage in microseconds. Returns 0 on success.
static int32_t taosGetCgroupCpuUsageUsec(int64_t *usageUsec) {
  if (usageUsec == NULL) return -1;

  int32_t cgroupVer = taosDetectCgroupVersion();
  if (cgroupVer == 2) {
    // cgroup v2: cpu.stat has "usage_usec <value>"
    TdFilePtr pFile = taosOpenFile(tsCgroupV2CpuStatFile, TD_FILE_READ | TD_FILE_STREAM);
    if (pFile == NULL) return -1;
    char line[256] = {0};
    while (taosGetsFile(pFile, sizeof(line), line) > 0) {
      if (strncmp(line, "usage_usec", 10) == 0) {
        if (sscanf(line + 10, " %" PRId64, usageUsec) != 1) {
          TAOS_SKIP_ERROR(taosCloseFile(&pFile));
          return -1;
        }
        TAOS_SKIP_ERROR(taosCloseFile(&pFile));
        return 0;
      }
    }
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    return -1;
  } else if (cgroupVer == 1) {
    // cgroup v1: cpuacct.usage is in nanoseconds
    int64_t usageNs = 0;
    if (taosReadCgroupInt64(tsCgroupV1CpuAcctFile, &usageNs) == 0) {
      *usageUsec = usageNs / 1000;
      return 0;
    }
    return -1;
  }
  return -1;
}
#endif  // !WINDOWS && !_TD_DARWIN_64 && !TD_ASTRA

int32_t taosGetCpuUsage(double *cpu_system, double *cpu_engine) {
  static int64_t lastSysUsed = -1;
  static int64_t lastSysTotal = -1;
  static int64_t lastProcTotal = -1;
  static int64_t curSysUsed = 0;
  static int64_t curSysTotal = 0;
  static int64_t curProcTotal = 0;
#if !defined(WINDOWS) && !defined(_TD_DARWIN_64) && !defined(TD_ASTRA)
  static int64_t lastCgroupUsageUsec = -1;
  static int64_t lastWallTimeUsec = -1;
#endif

  if (cpu_system != NULL) *cpu_system = 0;
  if (cpu_engine != NULL) *cpu_engine = 0;

  bool    cgroupUsed = false;

#if !defined(WINDOWS) && !defined(_TD_DARWIN_64) && !defined(TD_ASTRA)
  // Try container-aware CPU usage first
  int32_t cgroupVer = taosDetectCgroupVersion();
  int64_t cgroupUsageUsec = 0;

  if (cgroupVer > 0 && taosGetCgroupCpuUsageUsec(&cgroupUsageUsec) == 0) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) goto _proc_stat;
    int64_t wallTimeUsec = (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;

    if (lastCgroupUsageUsec >= 0 && lastWallTimeUsec >= 0) {
      int64_t deltaUsage = cgroupUsageUsec - lastCgroupUsageUsec;
      int64_t deltaWall = wallTimeUsec - lastWallTimeUsec;
      if (deltaWall > 0 && deltaUsage >= 0) {
        float numCores = 0;
        TAOS_SKIP_ERROR(taosGetCpuCores(&numCores, false));
        if (numCores <= 0) numCores = 1;
        if (cpu_system != NULL) {
          *cpu_system = (double)deltaUsage / (double)deltaWall / numCores * 100.0;
          if (*cpu_system > 100.0) *cpu_system = 100.0;
        }
        cgroupUsed = true;
      }
    }
    lastCgroupUsageUsec = cgroupUsageUsec;
    lastWallTimeUsec = wallTimeUsec;
  }

_proc_stat:
  ;
#endif

  SysCpuInfo  sysCpu = {0};
  ProcCpuInfo procCpu = {0};
  if (taosGetSysCpuInfo(&sysCpu) == 0 && taosGetProcCpuInfo(&procCpu) == 0) {
    curSysUsed = sysCpu.user + sysCpu.nice + sysCpu.system + sysCpu.wa + sysCpu.hi + sysCpu.si + sysCpu.st +
                 sysCpu.guest + sysCpu.guest_nice;
    curSysTotal = curSysUsed + sysCpu.idle;
    curProcTotal = procCpu.utime + procCpu.stime + procCpu.cutime + procCpu.cstime;

    if(lastSysUsed >= 0 && lastSysTotal >=0 && lastProcTotal >=0){
      if (curSysTotal - lastSysTotal > 0 && curSysUsed >= lastSysUsed && curProcTotal >= lastProcTotal) {
        if (!cgroupUsed && cpu_system != NULL) {
          *cpu_system = (curSysUsed - lastSysUsed) / (double)(curSysTotal - lastSysTotal) * 100;
        }
        if (cpu_engine != NULL) {
          *cpu_engine = (curProcTotal - lastProcTotal) / (double)(curSysTotal - lastSysTotal) * 100;
        }
      }
    }

    lastSysUsed = curSysUsed;
    lastSysTotal = curSysTotal;
    lastProcTotal = curProcTotal;
  }
  return 0;
}

#define __cpuid_fix(level, a, b, c, d) \
              __asm__("xor %%ecx, %%ecx\n" \
                      "cpuid\n" \
                      : "=a"(a), "=b"(b), "=c"(c), "=d"(d) \
                      : "0"(level))

// todo add for windows and mac
int32_t taosGetCpuInstructions(char* sse42, char* avx, char* avx2, char* fma, char* avx512) {
#ifdef WINDOWS
#elif defined(_TD_DARWIN_64)
#else

#ifdef _TD_X86_
  // Since the compiler is not support avx/avx2 instructions, the global variables always need to be
  // set to be false
  uint32_t eax = 0, ebx = 0, ecx = 0, edx = 0;

  int32_t ret = __get_cpuid(1, &eax, &ebx, &ecx, &edx);
  if (ret == 0) {
    return -1;  // failed to get the cpuid info
  }

  *sse42 = (char) ((ecx & bit_SSE4_2) == bit_SSE4_2);
  *avx   = (char) ((ecx & bit_AVX) == bit_AVX);
  *fma   = (char) ((ecx & bit_FMA) == bit_FMA);

  // work around a bug in GCC.
  // Ref to https://gcc.gnu.org/bugzilla/show_bug.cgi?id=77756
  __cpuid_fix(7u, eax, ebx, ecx, edx);
  *avx2 = (char) ((ebx & bit_AVX2) == bit_AVX2);
  *avx512 = (char)((ebx & bit_AVX512F) == bit_AVX512F);
#endif   // _TD_X86_
#endif

  return 0;
}

int32_t taosGetTotalMemory(int64_t *totalKB) {
  OS_PARAM_CHECK(totalKB);
#ifdef WINDOWS
  MEMORYSTATUSEX memsStat;
  memsStat.dwLength = sizeof(memsStat);
  if (!GlobalMemoryStatusEx(&memsStat)) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }

  *totalKB = memsStat.ullTotalPhys / 1024;
  return 0;
#elif defined(_TD_DARWIN_64)
  return 0;
#elif defined(TD_ASTRA) // TD_ASTRA_TODO
  *totalKB = (int64_t)256 * 1024;
  return 0;
#else
  int64_t pageSizeKB = tsPageSizeKB;
  if (pageSizeKB <= 0) {
    pageSizeKB = sysconf(_SC_PAGESIZE) / 1024;
  }
  *totalKB = (int64_t)(sysconf(_SC_PHYS_PAGES) * pageSizeKB);
  if(*totalKB <= 0) {
    return TAOS_SYSTEM_ERROR(ERRNO);
  }

  // Apply cgroup memory limit if available
  int32_t cgroupVer = taosDetectCgroupVersion();
  int64_t cgroupLimitBytes = INT64_MAX;
  if (cgroupVer == 2) {
    TAOS_SKIP_ERROR(taosReadCgroupInt64(tsCgroupV2MemMaxFile, &cgroupLimitBytes));
  } else if (cgroupVer == 1) {
    TAOS_SKIP_ERROR(taosReadCgroupInt64(tsCgroupV1MemLimitFile, &cgroupLimitBytes));
  }
  if (cgroupLimitBytes > 0 && cgroupLimitBytes < INT64_MAX) {
    int64_t cgroupLimitKB = cgroupLimitBytes / 1024;
    if (cgroupLimitKB > 0 && cgroupLimitKB < *totalKB) {
      *totalKB = cgroupLimitKB;
    }
  }

  return 0;
#endif
}

int32_t taosGetProcMemory(int64_t *usedKB) {
  OS_PARAM_CHECK(usedKB);
#ifdef WINDOWS
  unsigned bytes_used = 0;

#if defined(_WIN64) && defined(_MSC_VER)
  PROCESS_MEMORY_COUNTERS pmc;
  HANDLE                  cur_proc = GetCurrentProcess();

  if (GetProcessMemoryInfo(cur_proc, &pmc, sizeof(pmc))) {
    bytes_used = (unsigned)(pmc.WorkingSetSize + pmc.PagefileUsage);
  }
#endif

  *usedKB = bytes_used / 1024;
  return 0;
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  *usedKB = 0;
  return 0;
#else
  TdFilePtr pFile = taosOpenFile(tsProcMemFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    // printf("open file:%s failed", tsProcMemFile);
    return terrno;
  }

  ssize_t bytes = 0;
  char    line[1024] = {0};
  while (!taosEOFFile(pFile)) {
    bytes = taosGetsFile(pFile, sizeof(line), line);
    if (bytes <= 0) {
      break;
    }
    if (strstr(line, "VmRSS:") != NULL) {
      break;
    }
  }

  char tmp[10];
  (void)sscanf(line, "%s %" PRId64, tmp, usedKB);

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  
  return 0;
#endif
}

int32_t taosGetSysAvailMemory(int64_t *availSize) {
#ifdef WINDOWS
  MEMORYSTATUSEX memsStat;
  memsStat.dwLength = sizeof(memsStat);
  if (!GlobalMemoryStatusEx(&memsStat)) {
    return -1;
  }

  int64_t nMemFree = memsStat.ullAvailPhys;
  int64_t nMemTotal = memsStat.ullTotalPhys;

  *availSize = nMemTotal - nMemFree;
  return 0;
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  *availSize = 0;
  return 0;
#else
  // Try cgroup-aware available memory first
  int32_t cgroupVer = taosDetectCgroupVersion();
  int64_t cgroupLimit = 0;
  int64_t cgroupCurrent = 0;

  if (cgroupVer == 2) {
    if (taosReadCgroupInt64(tsCgroupV2MemMaxFile, &cgroupLimit) == 0 &&
        taosReadCgroupInt64(tsCgroupV2MemCurFile, &cgroupCurrent) == 0 &&
        cgroupLimit > 0 && cgroupLimit < INT64_MAX) {
      *availSize = (cgroupLimit > cgroupCurrent) ? (cgroupLimit - cgroupCurrent) : 0;
      return 0;
    }
  } else if (cgroupVer == 1) {
    // v1 uses a huge sentinel (near INT64_MAX) for "no limit"; also compare against physical memory
    int64_t physMemBytes = (int64_t)sysconf(_SC_PHYS_PAGES) * sysconf(_SC_PAGESIZE);
    if (taosReadCgroupInt64(tsCgroupV1MemLimitFile, &cgroupLimit) == 0 &&
        taosReadCgroupInt64(tsCgroupV1MemUsageFile, &cgroupCurrent) == 0 &&
        cgroupLimit > 0 && cgroupLimit < INT64_MAX && cgroupLimit < physMemBytes) {
      *availSize = (cgroupLimit > cgroupCurrent) ? (cgroupLimit - cgroupCurrent) : 0;
      return 0;
    }
  }

  // Fallback to /proc/meminfo
  TdFilePtr pFile = taosOpenFile("/proc/meminfo", TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  ssize_t bytes = 0;
  char    line[128] = {0};
  int32_t expectedSize = 13; //"MemAvailable:"
  while (!taosEOFFile(pFile)) {
    bytes = taosGetsFile(pFile, sizeof(line), line);
    if (bytes < 0) {
      break;
    }
    if (line[0] != 'M' && line[3] != 'A') {
      line[0] = 0;
      continue;
    }
    if (0 == strncmp(line, "MemAvailable:", expectedSize)) {
      break;
    }
  }

  if (0 == line[0]) {
    return TSDB_CODE_UNSUPPORT_OS;
  }
  
  char tmp[32];
  (void)sscanf(line, "%s %" PRId64, tmp, availSize);

  *availSize *= 1024;
  
  (void)taosCloseFile(&pFile);
  return 0;
#endif
}

static void taosGetMemValue(char* line, char* key, int64_t* value){
  if(value == NULL) return;
  *value = 0;
  if(line == NULL || line[0] == '\0') return;

  char *colon_pos = strchr(line, ':');
  if (colon_pos != NULL) {
    *colon_pos = '\0';
    if(sscanf(line, "%s", key) != 1){
      key[0] = '\0';
    }
    if (sscanf(colon_pos + 1, "%" PRId64, value) != 1) {
      *value = 0;
    }
  }
}

// Read "inactive_file" from cgroup memory.stat
static int64_t taosGetCgroupMemCache(const char *statFile) {
  TdFilePtr pFile = taosOpenFile(statFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) return 0;

  char    line[256] = {0};
  int64_t inactiveFile = 0;
  while (taosGetsFile(pFile, sizeof(line), line) > 0) {
    if (strncmp(line, "inactive_file", 13) == 0) {
      if (sscanf(line + 13, " %" PRId64, &inactiveFile) == 1) break;
    }
    // cgroup v1 uses "total_inactive_file"
    if (strncmp(line, "total_inactive_file", 19) == 0) {
      if (sscanf(line + 19, " %" PRId64, &inactiveFile) == 1) break;
    }
  }
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  return inactiveFile;
}

int32_t taosGetSysMemory(int64_t *usedKB, int64_t *freeKB, int64_t *cacheBufferKB) {
  OS_PARAM_CHECK(usedKB);
  OS_PARAM_CHECK(freeKB);
  OS_PARAM_CHECK(cacheBufferKB);
#ifdef WINDOWS
  MEMORYSTATUSEX memsStat;
  memsStat.dwLength = sizeof(memsStat);
  if (!GlobalMemoryStatusEx(&memsStat)) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }

  int64_t nMemFree = memsStat.ullAvailPhys / 1024;
  int64_t nMemTotal = memsStat.ullTotalPhys / 1024.0;

  *usedKB = nMemTotal - nMemFree;
  *freeKB = nMemFree;
  *cacheBufferKB = 0;
  return 0;
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA) // TD_ASTRA_TODO
  *usedKB = 0;
  *freeKB = 0;
  *cacheBufferKB = 0;
  return 0;
#else
  // Try cgroup-aware memory stats first
  int32_t cgroupVer = taosDetectCgroupVersion();
  int64_t cgroupLimit = 0;
  int64_t cgroupCurrent = 0;

  if (cgroupVer == 2) {
    if (taosReadCgroupInt64(tsCgroupV2MemMaxFile, &cgroupLimit) == 0 &&
        taosReadCgroupInt64(tsCgroupV2MemCurFile, &cgroupCurrent) == 0 &&
        cgroupLimit > 0 && cgroupLimit < INT64_MAX) {
      int64_t cache = taosGetCgroupMemCache(tsCgroupV2MemStatFile);
      *cacheBufferKB = cache / 1024;
      *usedKB = (cgroupCurrent > cache) ? (cgroupCurrent - cache) / 1024 : 0;
      *freeKB = (cgroupLimit > cgroupCurrent) ? (cgroupLimit - cgroupCurrent) / 1024 : 0;
      return 0;
    }
  } else if (cgroupVer == 1) {
    // v1 uses a huge sentinel (near INT64_MAX) for "no limit"; also compare against physical memory
    int64_t physMemBytes = (int64_t)sysconf(_SC_PHYS_PAGES) * sysconf(_SC_PAGESIZE);
    if (taosReadCgroupInt64(tsCgroupV1MemLimitFile, &cgroupLimit) == 0 &&
        taosReadCgroupInt64(tsCgroupV1MemUsageFile, &cgroupCurrent) == 0 &&
        cgroupLimit > 0 && cgroupLimit < INT64_MAX && cgroupLimit < physMemBytes) {
      int64_t cache = taosGetCgroupMemCache(tsCgroupV1MemStatFile);
      *cacheBufferKB = cache / 1024;
      *usedKB = (cgroupCurrent > cache) ? (cgroupCurrent - cache) / 1024 : 0;
      *freeKB = (cgroupLimit > cgroupCurrent) ? (cgroupLimit - cgroupCurrent) / 1024 : 0;
      return 0;
    }
  }

  // Fallback to /proc/meminfo
  TdFilePtr pFile = taosOpenFile("/proc/meminfo", TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  char    line[1024] = {0};
  char    key[1024] = {0};
  int64_t  value = 0;
  ssize_t bytes = 0;

  //MemTotal
  int64_t total = 0;

  //MemFree
  int64_t mfree = 0;

  //MemAvailable
  int64_t available = 0;

  //Buffers
  int64_t buffer = 0;

  //Cached
  int64_t cached = 0;

  //SwapCached ,Active, Inactive, Active(anon), Inactive(anon), Active(file), Inactive(file), Unevictable, Mlocked, SwapTotal

  //SwapFree
  int64_t swapFree = 0;

  //Dirty, Writeback, AnonPages, Mapped, Shmem, KReclaimable, Slab

  //SReclaimable
  int64_t sReclaimable = 0;

  for(int32_t i=0; i < 30; i++){
    bytes = taosGetsFile(pFile, sizeof(line), line);
    if (bytes < 0) {
      TAOS_SKIP_ERROR(taosCloseFile(&pFile));
      return terrno;
    }
    if (line[0] != 'M' && line[0] != 'B' && line[0] != 'C' && line[0] != 'S') {
      line[0] = 0;
      continue;
    }
    taosGetMemValue(line, key, &value);
    if(strncmp(key, "MemTotal", 1024) == 0) {total = value; continue;}
    if(strncmp(key, "MemFree", 1024) == 0) {mfree = value; continue;}
    if(strncmp(key, "MemAvailable", 1024) == 0) {available = value; continue;}
    if(strncmp(key, "Buffers", 1024) == 0) {buffer = value; continue;}
    if(strncmp(key, "Cached", 1024) == 0) {cached = value; continue;}
    if(strncmp(key, "SwapFree", 1024) == 0) {swapFree = value; continue;}
    if(strncmp(key, "SReclaimable", 1024) == 0) {sReclaimable = value; continue;}
  }

  //free   Unused memory (MemFree and SwapFree in /proc/meminfo)
  *freeKB = mfree;
  //buffers Memory used by kernel buffers (Buffers in /proc/meminfo)
  //cache  Memory used by the page cache and slabs (Cached and SReclaimable in /proc/meminfo)
  *cacheBufferKB = buffer + cached + sReclaimable;
  *usedKB = total - *freeKB - *cacheBufferKB;
  
  TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  return 0;
#endif
}

int32_t taosGetDiskSize(char *dataDir, SDiskSize *diskSize) {
  OS_PARAM_CHECK(dataDir);
  OS_PARAM_CHECK(diskSize);
#if defined(WINDOWS)
  unsigned _int64 i64FreeBytesToCaller;
  unsigned _int64 i64TotalBytes;
  unsigned _int64 i64FreeBytes;

  BOOL fResult = GetDiskFreeSpaceExA(dataDir, (PULARGE_INTEGER)&i64FreeBytesToCaller, (PULARGE_INTEGER)&i64TotalBytes,
                                     (PULARGE_INTEGER)&i64FreeBytes);
  if (fResult) {
    diskSize->total = (int64_t)(i64TotalBytes);
    diskSize->avail = (int64_t)(i64FreeBytesToCaller);
    diskSize->used = (int64_t)(i64TotalBytes - i64FreeBytes);
    return 0;
  } else {
    // printf("failed to get disk size, dataDir:%s errno:%s", tsDataDir, strerror(ERRNO));
    terrno = TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
    return terrno;
  }
#elif defined(_TD_DARWIN_64)
  struct statvfs info;
  if (statvfs(dataDir, &info)) {
    // printf("failed to get disk size, dataDir:%s errno:%s", tsDataDir, strerror(ERRNO));
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  } else {
    diskSize->total = info.f_blocks * info.f_frsize;
    diskSize->avail = info.f_bavail * info.f_frsize;
    diskSize->used = (info.f_blocks - info.f_bfree) * info.f_frsize;
    return 0;
  }
#elif defined(TD_ASTRA)  // TD_ASTRA_TODO
  //  if (-1 == ioctl(dataDir, FIOFSTATVFSGETBYNAME, &info)) { // TODO:try to check whether the API is available
  //     terrno = TAOS_SYSTEM_ERROR(ERRNO);
  //     return terrno;
  diskSize->total = 100LL * 1024 * 1024 * 1024;
  diskSize->avail = 50LL * 1024 * 1024 * 1024;
  diskSize->used = 50LL * 1024 * 1024 * 1024;
  //  } else {
  //    diskSize->total = info.f_blocks * info.f_frsize;
  //    diskSize->avail = info.f_bavail * info.f_frsize;
  //    diskSize->used = diskSize->total - diskSize->avail;
  //  }
  return 0;
#else
  struct statvfs info;
  if (-1 == statvfs(dataDir, &info)) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  } else {
    diskSize->total = info.f_blocks * info.f_frsize;
    diskSize->avail = info.f_bavail * info.f_frsize;
    diskSize->used = diskSize->total - diskSize->avail;
    
    return 0;
  }
#endif
}

int32_t taosGetProcIO(int64_t *rchars, int64_t *wchars, int64_t *read_bytes, int64_t *write_bytes) {
  OS_PARAM_CHECK(rchars);
  OS_PARAM_CHECK(wchars);
  OS_PARAM_CHECK(read_bytes);
  OS_PARAM_CHECK(write_bytes);
#ifdef WINDOWS
  IO_COUNTERS io_counter;
  if (GetProcessIoCounters(GetCurrentProcess(), &io_counter)) {
    *rchars = io_counter.ReadTransferCount;
    *wchars = io_counter.WriteTransferCount;
    *read_bytes = 0;
    *write_bytes = 0;
    return 0;
  }
  return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  *rchars = 0;
  *wchars = 0;
  *read_bytes = 0;
  *write_bytes = 0;
  return 0;
#else
  TdFilePtr pFile = taosOpenFile(tsProcIOFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  ssize_t bytes = 0;
  char    line[1024] = {0};
  char    tmp[24];
  int     readIndex = 0;

  while (!taosEOFFile(pFile)) {
    bytes = taosGetsFile(pFile, sizeof(line), line);
    if (bytes < 10) {
      break;
    }
    if (strstr(line, "rchar:") != NULL) {
      (void)sscanf(line, "%s %" PRId64, tmp, rchars);
      readIndex++;
    } else if (strstr(line, "wchar:") != NULL) {
      (void)sscanf(line, "%s %" PRId64, tmp, wchars);
      readIndex++;
    } else if (strstr(line, "read_bytes:") != NULL) {  // read_bytes
      (void)sscanf(line, "%s %" PRId64, tmp, read_bytes);
      readIndex++;
    } else if (strstr(line, "write_bytes:") != NULL) {  // write_bytes
      (void)sscanf(line, "%s %" PRId64, tmp, write_bytes);
      readIndex++;
    } else {
    }

    if (readIndex >= 4) break;
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  if (readIndex < 4) {
    return -1;
  }

  return 0;
#endif
}

int32_t taosGetProcIODelta(int64_t *rchars, int64_t *wchars, int64_t *read_bytes, int64_t *write_bytes) {
  if (rchars == NULL || wchars == NULL || read_bytes == NULL || write_bytes == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  static int64_t last_rchars = -1;
  static int64_t last_wchars = -1;
  static int64_t last_read_bytes = -1;
  static int64_t last_write_bytes = -1;
  static int64_t cur_rchars = 0;
  static int64_t cur_wchars = 0;
  static int64_t cur_read_bytes = 0;
  static int64_t cur_write_bytes = 0;
  int32_t code = taosGetProcIO(&cur_rchars, &cur_wchars, &cur_read_bytes, &cur_write_bytes);
  if (code == 0) {
    if(last_rchars >=0 && last_wchars >=0 && last_read_bytes >=0 && last_write_bytes >= 0){
      *rchars = cur_rchars - last_rchars;
      *wchars = cur_wchars - last_wchars;
      *read_bytes = cur_read_bytes - last_read_bytes;
      *write_bytes = cur_write_bytes - last_write_bytes;
    }
    else{
      *rchars = 0;
      *wchars = 0;
      *read_bytes = 0;
      *write_bytes = 0;
    }
    last_rchars = cur_rchars;
    last_wchars = cur_wchars;
    last_read_bytes = cur_read_bytes;
    last_write_bytes = cur_write_bytes;
  } else {
    return code;
  }
  return 0;
}
void taosSetDefaultProcIODelta(int64_t *rchars, int64_t *wchars, int64_t *read_bytes, int64_t *write_bytes) {
  if(rchars) *rchars = 0;
  if(wchars) *wchars = 0;
  if(read_bytes) *read_bytes = 0;
  if(write_bytes) *write_bytes = 0;
}

int32_t taosGetCardInfo(int64_t *receive_bytes, int64_t *transmit_bytes) {
  OS_PARAM_CHECK(receive_bytes);
  OS_PARAM_CHECK(transmit_bytes);
  *receive_bytes = 0;
  *transmit_bytes = 0;

#ifdef WINDOWS
  return 0;
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  return 0;
#else
  TdFilePtr pFile = taosOpenFile(tsSysNetFile, TD_FILE_READ | TD_FILE_STREAM);
  if (pFile == NULL) {
    return terrno;
  }

  ssize_t _bytes = 0;
  char    line[1024];

  while (!taosEOFFile(pFile)) {
    int64_t o_rbytes = 0;
    int64_t rpackts = 0;
    int64_t o_tbytes = 0;
    int64_t tpackets = 0;
    int64_t nouse1 = 0;
    int64_t nouse2 = 0;
    int64_t nouse3 = 0;
    int64_t nouse4 = 0;
    int64_t nouse5 = 0;
    int64_t nouse6 = 0;
    char    nouse0[200] = {0};

    _bytes = taosGetsFile(pFile, sizeof(line), line);
    if (_bytes <= 0) {
      break;
    }

    line[_bytes - 1] = 0;

    if (strstr(line, "lo:") != NULL) {
      continue;
    }

    (void)sscanf(line,
           "%s %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64 " %" PRId64
           " %" PRId64,
           nouse0, &o_rbytes, &rpackts, &nouse1, &nouse2, &nouse3, &nouse4, &nouse5, &nouse6, &o_tbytes, &tpackets);
    *receive_bytes += o_rbytes;
    *transmit_bytes += o_tbytes;
  }

  TAOS_SKIP_ERROR(taosCloseFile(&pFile));

  return 0;
#endif
}

int32_t taosGetCardInfoDelta(int64_t *receive_bytes, int64_t *transmit_bytes) {
  OS_PARAM_CHECK(receive_bytes);
  OS_PARAM_CHECK(transmit_bytes);
  static int64_t last_receive_bytes = -1;
  static int64_t last_transmit_bytes = -1;
  int64_t cur_receive_bytes = 0;
  int64_t cur_transmit_bytes = 0;
  int32_t code = taosGetCardInfo(&cur_receive_bytes, &cur_transmit_bytes);
  if (code == 0) {
    if(last_receive_bytes >= 0 && last_transmit_bytes >= 0){
      *receive_bytes = cur_receive_bytes - last_receive_bytes;
      *transmit_bytes = cur_transmit_bytes - last_transmit_bytes;
    }
    else{
      *receive_bytes = 0;
      *transmit_bytes = 0;
    }

    last_receive_bytes = cur_receive_bytes;
    last_transmit_bytes = cur_transmit_bytes;
  } else {
    return code;
  }
  return 0;
}
void taosSetDefaultCardInfoDelta(int64_t *receive_bytes, int64_t *transmit_bytes) {
  if (receive_bytes) *receive_bytes = 0;
  if (transmit_bytes) *transmit_bytes = 0;
}

#if 0
void taosKillSystem() {
#ifdef WINDOWS
  printf("function taosKillSystem, exit!");
  exit(0);
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
  printf("function taosKillSystem, exit!");
  exit(0);
#else
  // SIGINT
  (void)printf("%sd will shut down soon", CUS_PROMPT);
  (void)kill(tsProcId, 2);
#endif
}
#endif

#define UUIDLEN (36)
int32_t taosGetSystemUUIDLimit36(char *uid, int32_t uidlen) {
  OS_PARAM_CHECK(uid);
#ifdef WINDOWS
  GUID guid;
  HRESULT h = CoCreateGuid(&guid);
  if (h != S_OK) {
    return TAOS_SYSTEM_WINAPI_ERROR(GetLastError());
  }
  (void)snprintf(uid, uidlen, "%08X-%04X-%04X-%02X%02X-%02X%02X%02X%02X%02X%02X", guid.Data1, guid.Data2, guid.Data3,
           guid.Data4[0], guid.Data4[1], guid.Data4[2], guid.Data4[3], guid.Data4[4], guid.Data4[5], guid.Data4[6],
           guid.Data4[7]);

  return 0;
#elif defined(_TD_DARWIN_64)
  uuid_t uuid = {0};
  char   buf[UUIDLEN37];
  memset(buf, 0, UUIDLEN37);
  uuid_generate(uuid);
  // it's caller's responsibility to make enough space for `uid`, that's 36-char + 1-null
  uuid_unparse_lower(uuid, buf);
  (void)snprintf(uid, uidlen, "%.*s", (int)sizeof(buf), buf);
  return 0;
#elif defined(TD_ASTRA)
  const char *template = "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx";
  const char *hex_chars = "0123456789abcdef";
  int32_t     len = uidlen > 36 ? 36 : uidlen;

  for (int32_t i = 0; i < len; i++) {
    if (template[i] == 'x') {
      uid[i] = hex_chars[taosRand() & 15];
    } else if (template[i] == 'y') {
      uid[i] = hex_chars[(taosRand() & 3) + 8];  // 8, 9, a, or b
    } else {
      uid[i] = template[i];
    }
  }
  if (len >= 0) {
    uid[len] = 0;
  }

  return 0;
#else
  int64_t len = 0;

  // fd = open("/proc/sys/kernel/random/uuid", 0);
  TdFilePtr pFile = taosOpenFile("/proc/sys/kernel/random/uuid", TD_FILE_READ);
  if (pFile == NULL) {
    return terrno;
  } else {
    len = taosReadFile(pFile, uid, uidlen);
    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
    if (len < 0) {
      return terrno;
    }
  }
  if (len >= UUIDLEN + 1) {
    uid[len - 1] = 0;
  } else {
    uid[uidlen - 1] = 0;
  }

  return 0;
#endif
}

int32_t taosGetSystemUUIDLen(char *uid, int32_t uidlen) {
  if (uid == NULL || uidlen <= 0) {
    return TSDB_CODE_APP_ERROR;
  }
  int num = (uidlen % UUIDLEN == 0) ? (uidlen / UUIDLEN) : (uidlen / UUIDLEN + 1);
  int left = uidlen;
  for (int i = 0; i < num; ++i) {
    int32_t code = taosGetSystemUUIDLimit36(uid + i * UUIDLEN, left);
    if (code != 0) {
      return code;
    }
    left -= UUIDLEN;
  }
  return TSDB_CODE_SUCCESS;
}

char *taosGetCmdlineByPID(int pid) {
#ifdef WINDOWS
  return "";
#elif defined(_TD_DARWIN_64)
  static char cmdline[1024];
  SET_ERRNO(0);

  if (proc_pidpath(pid, cmdline, sizeof(cmdline)) <= 0) {
    fprintf(stderr, "PID is %d, %s", pid, strerror(ERRNO));
    return strerror(ERRNO);
  }

  return cmdline;
#elif defined(TD_ASTRA)
  return "";
#else
  static char cmdline[1024];
  (void)snprintf(cmdline, sizeof(cmdline), "/proc/%d/cmdline", pid);

  // int fd = open(cmdline, O_RDONLY);
  TdFilePtr pFile = taosOpenFile(cmdline, TD_FILE_READ);
  if (pFile != NULL) {
    int n = taosReadFile(pFile, cmdline, sizeof(cmdline) - 1);
    if (n < 0) n = 0;

    if (n > 0 && cmdline[n - 1] == '\n') --n;

    cmdline[n] = 0;

    TAOS_SKIP_ERROR(taosCloseFile(&pFile));
  } else {
    cmdline[0] = 0;
  }

  return cmdline;
#endif
}

int64_t taosGetOsUptime() {
#ifdef WINDOWS
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
#else
  struct sysinfo info;
  if (-1 == sysinfo(&info)) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  
  return (int64_t)info.uptime * 1000;
  
#endif
  return 0;
}

void taosSetCoreDump(bool enable) {
  if (!enable) return;
#ifdef WINDOWS
  /* Register vectored exception handler FIRST - it runs before SEH and can
   * catch heap corruption (STATUS_HEAP_CORRUPTION 0xC0000374) which may
   * bypass SetUnhandledExceptionFilter in some cases. */
  AddVectoredExceptionHandler(1, FlVectoredExceptionHandler);
  
  /* Also set the unhandled exception filter for normal crashes */
  SetUnhandledExceptionFilter(&FlCrashDump);
  
  /* Register CRT handlers for various runtime errors */
  _set_invalid_parameter_handler(FlInvalidParameterHandler);
  _set_purecall_handler(FlPureCallHandler);
  
  /* Handle abort() calls */
  signal(SIGABRT, FlAbortHandler);
  
#elif defined(_TD_DARWIN_64) || defined(TD_ASTRA)
#else
  // 1. set ulimit -c unlimited
  struct rlimit rlim;
  struct rlimit rlim_new;
  if (getrlimit(RLIMIT_CORE, &rlim) == 0) {
#ifndef _ALPINE
    // printf("the old unlimited para: rlim_cur=%" PRIu64 ", rlim_max=%" PRIu64, rlim.rlim_cur, rlim.rlim_max);
#else
    // printf("the old unlimited para: rlim_cur=%llu, rlim_max=%llu", rlim.rlim_cur, rlim.rlim_max);
#endif
    rlim_new.rlim_cur = RLIM_INFINITY;
    rlim_new.rlim_max = RLIM_INFINITY;
    if (setrlimit(RLIMIT_CORE, &rlim_new) != 0) {
      // printf("set unlimited fail, error: %s", strerror(ERRNO));
      rlim_new.rlim_cur = rlim.rlim_max;
      rlim_new.rlim_max = rlim.rlim_max;
      (void)setrlimit(RLIMIT_CORE, &rlim_new);
    }
  }

  if (getrlimit(RLIMIT_CORE, &rlim) == 0) {
#ifndef _ALPINE
    // printf("the new unlimited para: rlim_cur=%" PRIu64 ", rlim_max=%" PRIu64, rlim.rlim_cur, rlim.rlim_max);
#else
    // printf("the new unlimited para: rlim_cur=%llu, rlim_max=%llu", rlim.rlim_cur, rlim.rlim_max);
#endif
  }

#ifndef _TD_ARM_
  // 2. set the path for saving core file
  struct __sysctl_args args;

  int    old_usespid = 0;
  size_t old_len = 0;
  int    new_usespid = 1;
  size_t new_len = sizeof(new_usespid);

  int name[] = {CTL_KERN, KERN_CORE_USES_PID};

  (void)memset(&args, 0, sizeof(struct __sysctl_args));
  args.name = name;
  args.nlen = sizeof(name) / sizeof(name[0]);
  args.oldval = &old_usespid;
  args.oldlenp = &old_len;
  args.newval = &new_usespid;
  args.newlen = new_len;

  old_len = sizeof(old_usespid);

#if !defined(__loongarch64) && defined(SYS__sysctl)
  if (syscall(SYS__sysctl, &args) == -1) {
    // printf("_sysctl(kern_core_uses_pid) set fail: %s", strerror(ERRNO));
  }
#endif

  // printf("The old core_uses_pid[%" PRIu64 "]: %d", old_len, old_usespid);

  old_usespid = 0;
  old_len = 0;
  (void)memset(&args, 0, sizeof(struct __sysctl_args));
  args.name = name;
  args.nlen = sizeof(name) / sizeof(name[0]);
  args.oldval = &old_usespid;
  args.oldlenp = &old_len;

  old_len = sizeof(old_usespid);

#if !defined(__loongarch64) && defined(SYS__sysctl)
  if (syscall(SYS__sysctl, &args) == -1) {
    // printf("_sysctl(kern_core_uses_pid) get fail: %s", strerror(ERRNO));
  }
#endif

  // printf("The new core_uses_pid[%" PRIu64 "]: %d", old_len, old_usespid);
#endif
#endif
}

SysNameInfo taosGetSysNameInfo() {
#ifdef WINDOWS
  SysNameInfo info = {0};
  DWORD       dwVersion = GetVersion();

  char *tmp = NULL;
  tmp = getenv("OS");
  if (tmp != NULL) tstrncpy(info.sysname, tmp, sizeof(info.sysname));
  tmp = getenv("COMPUTERNAME");
  if (tmp != NULL) tstrncpy(info.nodename, tmp, sizeof(info.nodename));
  sprintf_s(info.release, sizeof(info.release), "%d", dwVersion & 0x0F);
  sprintf_s(info.version, sizeof(info.release), "%d", (dwVersion >> 8) & 0x0F);
  tmp = getenv("PROCESSOR_ARCHITECTURE");
  if (tmp != NULL) tstrncpy(info.machine, tmp, sizeof(info.machine));

  return info;
#elif defined(_TD_DARWIN_64)
  SysNameInfo info = {0};

  struct utsname uts;
  if (!uname(&uts)) {
    tstrncpy(info.sysname, uts.sysname, sizeof(info.sysname));
    tstrncpy(info.nodename, uts.nodename, sizeof(info.nodename));
    tstrncpy(info.release, uts.release, sizeof(info.release));
    tstrncpy(info.version, uts.version, sizeof(info.version));
    tstrncpy(info.machine, uts.machine, sizeof(info.machine));
  }

  char     localHostName[512];
  TAOS_SKIP_ERROR(taosGetlocalhostname(localHostName, 512));
  TdCmdPtr pCmd = taosOpenCmd("scutil --get LocalHostName");
  tstrncpy(info.nodename, localHostName, sizeof(info.nodename));

  return info;
#else
  SysNameInfo info = {0};
  struct utsname uts;
  if (!uname(&uts)) {
    tstrncpy(info.sysname, uts.sysname, sizeof(info.sysname));
    tstrncpy(info.nodename, uts.nodename, sizeof(info.nodename));
    tstrncpy(info.release, uts.release, sizeof(info.release));
    tstrncpy(info.version, uts.version, sizeof(info.version));
    tstrncpy(info.machine, uts.machine, sizeof(info.machine));
  } else {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
  }

  return info;
#endif
}

bool taosCheckCurrentInDll() {
#ifdef WINDOWS
  MEMORY_BASIC_INFORMATION mbi;
  char                     path[PATH_MAX] = {0};
  GetModuleFileName(
      ((VirtualQuery(taosCheckCurrentInDll, &mbi, sizeof(mbi)) != 0) ? (HMODULE)mbi.AllocationBase : NULL), path,
      PATH_MAX);
  int strLastIndex = strlen(path);
  if ((path[strLastIndex - 3] == 'd' || path[strLastIndex - 3] == 'D') &&
      (path[strLastIndex - 2] == 'l' || path[strLastIndex - 2] == 'L') &&
      (path[strLastIndex - 1] == 'l' || path[strLastIndex - 1] == 'L')) {
    return true;
  }
  return false;
#else
  return false;
#endif
}

#ifdef _TD_DARWIN_64
int32_t taosGetMaclocalhostnameByCommand(char *hostname, size_t maxLen) {
  TdCmdPtr pCmd = taosOpenCmd("scutil --get LocalHostName");
  if (pCmd != NULL) {
    if (taosGetsCmd(pCmd, maxLen - 1, hostname) > 0) {
      int len = strlen(hostname);
      if (hostname[len - 1] == '\n') {
        hostname[len - 1] = '\0';
      }
      return 0;
    }
    taosCloseCmd(&pCmd);
  }
  return TAOS_SYSTEM_ERROR(ERRNO);
}

int32_t getMacLocalHostNameBySCD(char *hostname, size_t maxLen) {
  SCDynamicStoreRef store = SCDynamicStoreCreate(NULL, CFSTR(""), NULL, NULL);
  CFStringRef       hostname_cfstr = SCDynamicStoreCopyLocalHostName(store);
  if (hostname_cfstr != NULL) {
    CFStringGetCString(hostname_cfstr, hostname, maxLen - 1, kCFStringEncodingMacRoman);
    CFRelease(hostname_cfstr);
  } else {
    return -1;
  }
  CFRelease(store);
  return 0;
}
#endif

int32_t taosGetlocalhostname(char *hostname, size_t maxLen) {
  OS_PARAM_CHECK(hostname);
#ifdef _TD_DARWIN_64
  int res = getMacLocalHostNameBySCD(hostname, maxLen);
  if (res != 0) {
    return taosGetMaclocalhostnameByCommand(hostname, maxLen);
  } else {
    return 0;
  }
#else
  int r = gethostname(hostname, maxLen);
  if (-1 == r) {
    terrno = TAOS_SYSTEM_ERROR(ERRNO);
    return terrno;
  }
  return r;
#endif
}

// --- CPU Affinity Management ---

// Forward-declare config variables from tglobal.h to avoid circular dependency
extern bool    tsEnableCpuAffinity;
extern int32_t tsManagementCpuCores;
extern int32_t tsReadCpuCores;
extern int32_t tsOtherCpuCores;

static SCpuAllocStatus gCpuAllocStatus = {0};

#ifdef __linux__
int32_t taosGetAvailableCpuSet(cpu_set_t *cpuset) {
  CPU_ZERO(cpuset);
  if (sched_getaffinity(0, sizeof(cpu_set_t), cpuset) != 0) {
    // Fallback: set all cores based on tsNumOfCores
    for (int i = 0; i < (int)tsNumOfCores; i++) {
      CPU_SET(i, cpuset);
    }
    return (int32_t)tsNumOfCores;
  }
  return CPU_COUNT(cpuset);
}
#endif

int32_t taosInitCpuAllocation(void) {
  memset(&gCpuAllocStatus, 0, sizeof(gCpuAllocStatus));

  if (!tsEnableCpuAffinity) {
    gCpuAllocStatus.enabled = false;
    uInfo("CPU affinity disabled by configuration (enableCpuAffinity=0)");
    return 0;
  }

#ifdef __linux__
  cpu_set_t availSet;
  int32_t   totalCores = taosGetAvailableCpuSet(&availSet);
  if (totalCores > TAOS_MAX_CPU_CORES) {
    uWarn("System has %d cores, but TDengine CPU affinity only supports up to %d. Capping to %d.", totalCores,
          TAOS_MAX_CPU_CORES, TAOS_MAX_CPU_CORES);
    totalCores = TAOS_MAX_CPU_CORES;
  }
#else
  int32_t totalCores = (int32_t)tsNumOfCores;
  if (totalCores > TAOS_MAX_CPU_CORES) totalCores = TAOS_MAX_CPU_CORES;
#endif

  gCpuAllocStatus.totalCores = totalCores;

  // Disable affinity if fewer than 3 cores available
  if (totalCores < 3) {
    gCpuAllocStatus.enabled = false;
    uWarn("CPU affinity disabled: only %d cores available, need >= 3", totalCores);
    return 0;
  }

  // Validate: managementCpuCores must leave at least 2 for write + read
  if (tsManagementCpuCores > totalCores - 2) {
    uError("managementCpuCores %d exceeds maximum %d (totalCores=%d)", tsManagementCpuCores, totalCores - 2,
           totalCores);
    return TSDB_CODE_INVALID_CFG_VALUE;
  }

  int32_t mgmt = tsManagementCpuCores;

  // Use explicit core counts from config
  int32_t readCount = tsReadCpuCores;
  int32_t writeCount = tsOtherCpuCores;

  // Validate sum does not exceed available cores
  if (mgmt + readCount + writeCount > totalCores) {
    uError("CPU core sum exceeds total: management=%d + read=%d + write=%d > total=%d", mgmt, readCount, writeCount,
           totalCores);
    return TSDB_CODE_INVALID_CFG_VALUE;
  }

  // Collect available core IDs in sorted order
  int32_t coreIds[TAOS_MAX_CPU_CORES];
  int32_t nCores = 0;
#ifdef __linux__
  for (int i = 0; i < CPU_SETSIZE && nCores < totalCores; i++) {
    if (CPU_ISSET(i, &availSet)) {
      coreIds[nCores++] = i;
    }
  }
#else
  for (int i = 0; i < totalCores && i < TAOS_MAX_CPU_CORES; i++) {
    coreIds[nCores++] = i;
  }
#endif

  // Assign core IDs: management first, then write, then read
  int32_t idx = 0;

  // Management set
  gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].category = THREAD_CAT_MANAGEMENT;
  gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].count = mgmt;
#ifdef __linux__
  CPU_ZERO(&gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].mask);
#endif
  for (int32_t i = 0; i < mgmt; i++, idx++) {
    gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].coreIds[i] = coreIds[idx];
#ifdef __linux__
    CPU_SET(coreIds[idx], &gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].mask);
#endif
  }

  // Write set
  gCpuAllocStatus.sets[THREAD_CAT_WRITE].category = THREAD_CAT_WRITE;
  gCpuAllocStatus.sets[THREAD_CAT_WRITE].count = writeCount;
#ifdef __linux__
  CPU_ZERO(&gCpuAllocStatus.sets[THREAD_CAT_WRITE].mask);
#endif
  for (int32_t i = 0; i < writeCount; i++, idx++) {
    gCpuAllocStatus.sets[THREAD_CAT_WRITE].coreIds[i] = coreIds[idx];
#ifdef __linux__
    CPU_SET(coreIds[idx], &gCpuAllocStatus.sets[THREAD_CAT_WRITE].mask);
#endif
  }

  // Read set
  gCpuAllocStatus.sets[THREAD_CAT_READ].category = THREAD_CAT_READ;
  gCpuAllocStatus.sets[THREAD_CAT_READ].count = readCount;
#ifdef __linux__
  CPU_ZERO(&gCpuAllocStatus.sets[THREAD_CAT_READ].mask);
#endif
  for (int32_t i = 0; i < readCount; i++, idx++) {
    gCpuAllocStatus.sets[THREAD_CAT_READ].coreIds[i] = coreIds[idx];
#ifdef __linux__
    CPU_SET(coreIds[idx], &gCpuAllocStatus.sets[THREAD_CAT_READ].mask);
#endif
  }

  gCpuAllocStatus.enabled = true;

  // Startup logging
  char mgmtIds[512] = {0}, writeIds[512] = {0}, readIds[512] = {0};
  int  off;

  off = 0;
  for (int32_t i = 0; i < gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].count; i++) {
    off += snprintf(mgmtIds + off, sizeof(mgmtIds) - off, "%s%d", i > 0 ? "," : "",
                    gCpuAllocStatus.sets[THREAD_CAT_MANAGEMENT].coreIds[i]);
  }
  off = 0;
  for (int32_t i = 0; i < gCpuAllocStatus.sets[THREAD_CAT_WRITE].count; i++) {
    off += snprintf(writeIds + off, sizeof(writeIds) - off, "%s%d", i > 0 ? "," : "",
                    gCpuAllocStatus.sets[THREAD_CAT_WRITE].coreIds[i]);
  }
  off = 0;
  for (int32_t i = 0; i < gCpuAllocStatus.sets[THREAD_CAT_READ].count; i++) {
    off += snprintf(readIds + off, sizeof(readIds) - off, "%s%d", i > 0 ? "," : "",
                    gCpuAllocStatus.sets[THREAD_CAT_READ].coreIds[i]);
  }

  uInfo("CPU affinity enabled: management=%d cores [%s], write=%d cores [%s], read=%d cores [%s]", mgmt, mgmtIds,
        writeCount, writeIds, readCount, readIds);

  return 0;
}

void taosSetCpuAffinity(EThreadCategory category) {
  if (!gCpuAllocStatus.enabled) {
    return;
  }

  if (category < 0 || category >= THREAD_CAT_COUNT) {
    uError("failed to set CPU affinity for category:%d", category);
    return;
  }

#ifdef __linux__
  int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &gCpuAllocStatus.sets[category].mask);
  if (rc != 0) {
    uError("failed to set CPU affinity for category %d: %s", category, strerror(rc));
    return;
  }
#elif defined(WINDOWS)
  // A Windows affinity mask is DWORD_PTR wide and is relative to the thread's
  // processor group, which is the group the assigned core ids are taken from
  // (they are enumerated by taosGetSystemInfo() for the current group).
  const SCpuCoreSet *pSet = &gCpuAllocStatus.sets[category];
  const int32_t      bits = (int32_t)(sizeof(DWORD_PTR) * 8);

  DWORD_PTR mask = 0;
  int32_t   applied = 0;
  int32_t   dropped = 0;
  for (int32_t i = 0; i < pSet->count; i++) {
    int32_t id = pSet->coreIds[i];
    if (id < 0 || id >= bits) {
      dropped++;
      continue;
    }
    mask |= ((DWORD_PTR)1 << id);
    applied++;
  }

  if (applied == 0) {
    uError("failed to set CPU affinity for category %d: no valid core id assigned", category);
    return;
  }

  if (SetThreadAffinityMask(GetCurrentThread(), mask) == 0) {
    uError("failed to set CPU affinity for category %d, mask %" PRIu64 ": error %d", category, (uint64_t)mask,
           (int32_t)GetLastError());
    return;
  }

  if (dropped > 0) {
    static int32_t logged = 0;
    if (logged == 0) {
      logged = 1;
      uWarn("CPU affinity: %d assigned core(s) are outside the current processor group and cannot be bound on "
            "Windows",
            dropped);
    }
  }
#else
  static bool logged = false;
  if (!logged) {
    uInfo("CPU affinity not supported on this platform");
    logged = true;
  }
#endif

  return;
}

const SCpuAllocStatus *taosGetCpuAllocStatus(void) { return &gCpuAllocStatus; }
