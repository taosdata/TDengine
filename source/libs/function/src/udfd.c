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

#ifdef USE_UDF
// clang-format off
#include "uv.h"
#include "os.h"
#include "fnLog.h"
#include "thash.h"

#include "tudf.h"
#include "tudfInt.h"
#include "version.h"

#include "tdatablock.h"
#include "tdataformat.h"
#include "tglobal.h"
#include "tmsg.h"
#include "trpc.h"
#include "tmisce.h"
#include "tversion.h"
#include "dmUtil.h"
// clang-format on

#define UDFD_MAX_SCRIPT_PLUGINS 64
#define UDFD_MAX_SCRIPT_TYPE    1
#define UDFD_MAX_PLUGIN_FUNCS   9

typedef struct SUdfCPluginCtx {
  uv_lib_t lib;

  TUdfScalarProcFunc scalarProcFunc;

  TUdfAggStartFunc   aggStartFunc;
  TUdfAggProcessFunc aggProcFunc;
  TUdfAggFinishFunc  aggFinishFunc;

  TUdfInitFunc    initFunc;
  TUdfDestroyFunc destroyFunc;
} SUdfCPluginCtx;

int32_t udfdCPluginOpen(SScriptUdfEnvItem *items, int numItems) { return 0; }

int32_t udfdCPluginClose() { return 0; }

int32_t udfdCPluginUdfInitLoadInitDestoryFuncs(SUdfCPluginCtx *udfCtx, const char *udfName) {
  TAOS_UDF_CHECK_PTR_RCODE(udfCtx, udfName);
  char  initFuncName[TSDB_FUNC_NAME_LEN + 6] = {0};
  char *initSuffix = "_init";
  snprintf(initFuncName, sizeof(initFuncName), "%s%s", udfName, initSuffix);
  TAOS_CHECK_RETURN(uv_dlsym(&udfCtx->lib, initFuncName, (void **)(&udfCtx->initFunc)));

  char  destroyFuncName[TSDB_FUNC_NAME_LEN + 9] = {0};
  char *destroySuffix = "_destroy";
  snprintf(destroyFuncName, sizeof(destroyFuncName), "%s%s", udfName, destroySuffix);
  TAOS_CHECK_RETURN(uv_dlsym(&udfCtx->lib, destroyFuncName, (void **)(&udfCtx->destroyFunc)));
  return 0;
}

int32_t udfdCPluginUdfInitLoadAggFuncs(SUdfCPluginCtx *udfCtx, const char *udfName) {
  TAOS_UDF_CHECK_PTR_RCODE(udfCtx, udfName);
  char processFuncName[TSDB_FUNC_NAME_LEN] = {0};
  snprintf(processFuncName, sizeof(processFuncName), "%s", udfName); 
  TAOS_CHECK_RETURN(uv_dlsym(&udfCtx->lib, processFuncName, (void **)(&udfCtx->aggProcFunc)));

  char  startFuncName[TSDB_FUNC_NAME_LEN + 7] = {0};
  char *startSuffix = "_start";
  snprintf(startFuncName, sizeof(startFuncName), "%s%s", processFuncName, startSuffix);
  TAOS_CHECK_RETURN(uv_dlsym(&udfCtx->lib, startFuncName, (void **)(&udfCtx->aggStartFunc)));

  char  finishFuncName[TSDB_FUNC_NAME_LEN + 8] = {0};
  char *finishSuffix = "_finish";
  snprintf(finishFuncName, sizeof(finishFuncName), "%s%s", processFuncName, finishSuffix);
  TAOS_CHECK_RETURN(uv_dlsym(&udfCtx->lib, finishFuncName, (void **)(&udfCtx->aggFinishFunc)));

  return 0;
}

int32_t udfdCPluginUdfInit(SScriptUdfInfo *udf, void **pUdfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(udf, pUdfCtx);
  int32_t         err = 0;
  SUdfCPluginCtx *udfCtx = taosMemoryCalloc(1, sizeof(SUdfCPluginCtx));
  if (NULL == udfCtx) {
    return terrno;
  }
  err = uv_dlopen(udf->path, &udfCtx->lib);
  if (err != 0) {
    fnError("cannot load library %s. error: %s, %s", udf->path, uv_strerror(err), udfCtx->lib.errmsg);
    taosMemoryFree(udfCtx);
    return TSDB_CODE_UDF_LOAD_UDF_FAILURE;
  }
  const char *udfName = udf->name;

  err = udfdCPluginUdfInitLoadInitDestoryFuncs(udfCtx, udfName);
  if (err != 0) {
    fnError("cannot load init/destroy functions. error: %d", err);
    err = TSDB_CODE_UDF_LOAD_UDF_FAILURE;
    goto _exit;
  }

  if (udf->funcType == UDF_FUNC_TYPE_SCALAR) {
    char processFuncName[TSDB_FUNC_NAME_LEN] = {0};
    snprintf(processFuncName, sizeof(processFuncName), "%s", udfName);
    if (uv_dlsym(&udfCtx->lib, processFuncName, (void **)(&udfCtx->scalarProcFunc)) != 0) {
      fnError("cannot load library function %s. error: %s", processFuncName, uv_strerror(err));
      err = TSDB_CODE_UDF_LOAD_UDF_FAILURE;
      goto _exit;
    }
  } else if (udf->funcType == UDF_FUNC_TYPE_AGG) {
    err = udfdCPluginUdfInitLoadAggFuncs(udfCtx, udfName);
    if (err != 0) {
      fnError("cannot load aggregation functions. error: %d", err);
      err = TSDB_CODE_UDF_LOAD_UDF_FAILURE;
      goto _exit;
    }
  }

  if (udfCtx->initFunc) {
    err = (udfCtx->initFunc)();
    if (err != 0) {
      fnError("udf init function failed. error: %d", err);
      goto _exit;
    }
  }
  *pUdfCtx = udfCtx;
  return 0;
_exit:
  uv_dlclose(&udfCtx->lib);
  taosMemoryFree(udfCtx);
  return err;
}

int32_t udfdCPluginUdfDestroy(void *udfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(udfCtx);
  SUdfCPluginCtx *ctx = udfCtx;
  int32_t         code = 0;
  if (ctx->destroyFunc) {
    code = (ctx->destroyFunc)();
  }
  uv_dlclose(&ctx->lib);
  taosMemoryFree(ctx);
  return code;
}

int32_t udfdCPluginUdfScalarProc(SUdfDataBlock *block, SUdfColumn *resultCol, void *udfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(block, resultCol, udfCtx);
  SUdfCPluginCtx *ctx = udfCtx;
  if (ctx->scalarProcFunc) {
    return ctx->scalarProcFunc(block, resultCol);
  } else {
    fnError("udfd c plugin scalar proc not implemented");
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
}

int32_t udfdCPluginUdfAggStart(SUdfInterBuf *buf, void *udfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(buf, udfCtx);
  SUdfCPluginCtx *ctx = udfCtx;
  if (ctx->aggStartFunc) {
    return ctx->aggStartFunc(buf);
  } else {
    fnError("udfd c plugin aggregation start not implemented");
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
  return 0;
}

int32_t udfdCPluginUdfAggProc(SUdfDataBlock *block, SUdfInterBuf *interBuf, SUdfInterBuf *newInterBuf, void *udfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(block, interBuf, newInterBuf, udfCtx);
  SUdfCPluginCtx *ctx = udfCtx;
  if (ctx->aggProcFunc) {
    return ctx->aggProcFunc(block, interBuf, newInterBuf);
  } else {
    fnError("udfd c plugin aggregation process not implemented");
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
}

// int32_t udfdCPluginUdfAggMerge(SUdfInterBuf *inputBuf1, SUdfInterBuf *inputBuf2, SUdfInterBuf *outputBuf,
//                                void *udfCtx) {
//   TAOS_UDF_CHECK_PTR_RCODE(inputBuf1, inputBuf2, outputBuf, udfCtx);
//   SUdfCPluginCtx *ctx = udfCtx;
//   if (ctx->aggMergeFunc) {
//     return ctx->aggMergeFunc(inputBuf1, inputBuf2, outputBuf);
//   } else {
//     fnError("udfd c plugin aggregation merge not implemented");
//     return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
//   }
// }

int32_t udfdCPluginUdfAggFinish(SUdfInterBuf *buf, SUdfInterBuf *resultData, void *udfCtx) {
  TAOS_UDF_CHECK_PTR_RCODE(buf, resultData, udfCtx);
  SUdfCPluginCtx *ctx = udfCtx;
  if (ctx->aggFinishFunc) {
    return ctx->aggFinishFunc(buf, resultData);
  } else {
    fnError("udfd c plugin aggregation finish not implemented");
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
  return 0;
}

// for c, the function pointer are filled directly and libloaded = true;
// for others, dlopen/dlsym to find function pointers
typedef struct SUdfScriptPlugin {
  int8_t scriptType;

  char     libPath[PATH_MAX];
  bool     libLoaded;
  uv_lib_t lib;

  TScriptUdfScalarProcFunc udfScalarProcFunc;
  TScriptUdfAggStartFunc   udfAggStartFunc;
  TScriptUdfAggProcessFunc udfAggProcFunc;
  TScriptUdfAggMergeFunc   udfAggMergeFunc;
  TScriptUdfAggFinishFunc  udfAggFinishFunc;

  TScriptUdfInitFunc    udfInitFunc;
  TScriptUdfDestoryFunc udfDestroyFunc;

  TScriptOpenFunc  openFunc;
  TScriptCloseFunc closeFunc;
} SUdfScriptPlugin;

typedef struct SUdfdContext {
  uv_loop_t  *loop;
  uv_pipe_t   ctrlPipe;
  uv_signal_t intrSignal;
  char        listenPipeName[PATH_MAX + UDF_LISTEN_PIPE_NAME_LEN + 2];
  uv_pipe_t   listeningPipe;

  void     *clientRpc;
  SCorEpSet mgmtEp;

  uv_mutex_t udfsMutex;
  SHashObj  *udfsHash;

  uv_mutex_t handlesMutex;
  SHashObj  *handlesHash;
  SHashObj  *connHandlesHash;
  int64_t    nextHandleId;
  int64_t    nextConnId;

  uv_mutex_t        scriptPluginsMutex;
  SUdfScriptPlugin *scriptPlugins[UDFD_MAX_SCRIPT_PLUGINS];

  SArray *residentFuncs;

  char udfDataDir[PATH_MAX];
  bool printVersion;
} SUdfdContext;

SUdfdContext global;

struct SUdfdUvConn;
struct SUvUdfWork;
struct SUdfcFuncHandle;

typedef struct SUdfdUvConn {
  uv_stream_t *client;
  int64_t      connId;
  uv_work_t    cleanupWork;
  struct SUdfcFuncHandle *handlesToRelease;
  char        *inputBuf;
  int32_t      inputLen;
  int32_t      inputCap;
  int32_t      inputTotal;

  struct SUvUdfWork *pWorkList;  // head of work list
} SUdfdUvConn;

typedef struct SUvUdfWork {
  SUdfdUvConn *conn;
  volatile int64_t connId;
  uv_buf_t     input;
  uv_buf_t     output;

  struct SUvUdfWork *pWorkNext;
} SUvUdfWork;

typedef enum { UDF_STATE_INIT = 0, UDF_STATE_LOADING, UDF_STATE_READY } EUdfState;

typedef struct SUdf {
  char    name[TSDB_FUNC_NAME_LEN + 1];
  int32_t version;
  int64_t createdTime;

  int8_t  funcType;
  int8_t  scriptType;
  int8_t  outputType;
  int32_t outputLen;
  int32_t bufSize;

  char path[PATH_MAX];

  int32_t    refCount;
  EUdfState  state;
  uv_mutex_t lock;
  uv_cond_t  condReady;
  bool       resident;

  SUdfScriptPlugin *scriptPlugin;
  void             *scriptUdfCtx;

  int64_t lastFetchTime;  // last fetch time in milliseconds
  bool    expired;
  int32_t loadCode;
} SUdf;

typedef struct SUdfcFuncHandle {
  int64_t id;
  int64_t ownerConnId;
  int32_t refCount;
  SUdf   *udf;
  struct SUdfcFuncHandle *next;
  struct SUdfcFuncHandle *ownerNext;
} SUdfcFuncHandle;

typedef enum EUdfdRpcReqRspType {
  UDFD_RPC_MNODE_CONNECT = 0,
  UDFD_RPC_RETRIVE_FUNC,
} EUdfdRpcReqRspType;

typedef struct SUdfdRpcSendRecvInfo {
  EUdfdRpcReqRspType rpcType;
  int32_t            code;
  void              *param;
  uv_sem_t           resultSem;
} SUdfdRpcSendRecvInfo;

static void    udfdProcessRpcRsp(void *parent, SRpcMsg *pMsg, SEpSet *pEpSet);
static int32_t udfdFillUdfInfoFromMNode(void *clientRpc, char *udfName, SUdf *udf);
static int32_t udfdConnectToMnode();
static bool    udfdRpcRfp(int32_t code, tmsg_t msgType);
static int     initEpSetFromCfg(const char *firstEp, const char *secondEp, SCorEpSet *pEpSet);
static int32_t udfdOpenClientRpc();
static void    udfdCloseClientRpc();

static void udfdProcessSetupRequest(SUvUdfWork *uvUdf, SUdfRequest *request);
static void udfdProcessCallRequest(SUvUdfWork *uvUdf, SUdfRequest *request);
static void udfdProcessTeardownRequest(SUvUdfWork *uvUdf, SUdfRequest *request);
static void udfdProcessRequest(uv_work_t *req);
static void udfdOnWrite(uv_write_t *req, int status);
static void udfdSendResponse(uv_work_t *work, int status);
static void udfdAllocBuffer(uv_handle_t *handle, size_t suggestedSize, uv_buf_t *buf);
static bool isUdfdUvMsgComplete(SUdfdUvConn *pipe);
static void udfdHandleRequest(SUdfdUvConn *conn);
static void udfdPipeCloseCb(uv_handle_t *pipe);
static void udfdUvHandleError(SUdfdUvConn *conn) {
  if (conn != NULL && conn->client != NULL && !uv_is_closing((uv_handle_t *)conn->client)) {
    uv_close((uv_handle_t *)conn->client, udfdPipeCloseCb);
  }
}
static void udfdPipeRead(uv_stream_t *client, ssize_t nread, const uv_buf_t *buf);
static void udfdOnNewConnection(uv_stream_t *server, int status);

static void    udfdIntrSignalHandler(uv_signal_t *handle, int signum);
static void    removeListeningPipe();

static void    udfdPrintVersion();
static int32_t udfdParseArgs(int32_t argc, char *argv[]);
static int32_t udfdInitLog();

static void    udfdCtrlAllocBufCb(uv_handle_t *handle, size_t suggested_size, uv_buf_t *buf);
static void    udfdCtrlReadCb(uv_stream_t *q, ssize_t nread, const uv_buf_t *buf);
static int32_t udfdUvInit();
static void    udfdCloseWalkCb(uv_handle_t *handle, void *arg);
static void    udfdRun();
static void    udfdConnectMnodeThreadFunc(void *args);

int32_t udfdNewUdf(SUdf **pUdf,  const char *udfName);
void  udfdGetFuncBodyPath(const SUdf *udf, char *path);

int32_t udfdInitializeCPlugin(SUdfScriptPlugin *plugin) {
  TAOS_UDF_CHECK_PTR_RCODE(plugin);
  plugin->scriptType = TSDB_FUNC_SCRIPT_BIN_LIB;
  plugin->openFunc = udfdCPluginOpen;
  plugin->closeFunc = udfdCPluginClose;
  plugin->udfInitFunc = udfdCPluginUdfInit;
  plugin->udfDestroyFunc = udfdCPluginUdfDestroy;
  plugin->udfScalarProcFunc = udfdCPluginUdfScalarProc;
  plugin->udfAggStartFunc = udfdCPluginUdfAggStart;
  plugin->udfAggProcFunc = udfdCPluginUdfAggProc;
  // plugin->udfAggMergeFunc = udfdCPluginUdfAggMerge;
  plugin->udfAggFinishFunc = udfdCPluginUdfAggFinish;

  SScriptUdfEnvItem items[1] = {{"LD_LIBRARY_PATH", tsUdfdLdLibPath}};
  int32_t           err = plugin->openFunc(items, 1);
  if (err != 0) return err;
  return 0;
}

int32_t udfdLoadSharedLib(char *libPath, uv_lib_t *pLib, const char *funcName[], void **func[], int numOfFuncs) {
  TAOS_UDF_CHECK_PTR_RCODE(libPath, pLib, funcName, func);

#if !defined(WINDOWS)
  if (strchr(libPath, '/') == NULL) {
    fnDebug("udf plugin load by soname: %s", libPath);
  }
#endif

  int err = uv_dlopen(libPath, pLib);
  if (err != 0) {
    fnError("cannot load library %s. error: %s, %s", libPath, uv_strerror(err), pLib->errmsg);
    return TSDB_CODE_UDF_LOAD_UDF_FAILURE;
  }

  for (int i = 0; i < numOfFuncs; ++i) {
    err = uv_dlsym(pLib, funcName[i], func[i]);
    if (err != 0) {
      fnError("load library function failed. lib %s function %s", libPath, funcName[i]);
    }
  }

  fnDebug("udf plugin loaded: %s", libPath);
  return 0;
}

// ---------------------------------------------------------------------------
// Linux/macOS: Pre-load libpython with RTLD_GLOBAL so taospyudf can resolve
// Python symbols at load time.
// ---------------------------------------------------------------------------
#if !defined(WINDOWS)

static void *udfdPythonLibHandle = NULL;

static void udfdPreloadPythonLibrary(void) {
  // 1. If PYTHONHOME is set, look there first
  char pythonHome[PATH_MAX] = {0};
  bool hasPythonHome = (taosGetEnv("PYTHONHOME", pythonHome, sizeof(pythonHome)) > 0);

  // Try versions from newest to oldest
  static const char *pyVersions[] = {
      "3.15", "3.14", "3.13", "3.12", "3.11", "3.10", "3.9", NULL};

  char libPath[PATH_MAX] = {0};

  // 0. If udfdLdLibPath is configured, try absolute paths first.
  if (tsUdfdLdLibPath[0] != '\0') {
    char pathList[sizeof(tsUdfdLdLibPath)] = {0};
    tstrncpy(pathList, tsUdfdLdLibPath, sizeof(pathList));

    char *saveptr = NULL;
    char *dir = strtok_r(pathList, ":", &saveptr);
    while (dir != NULL) {
      if (dir[0] != '\0') {
        for (int v = 0; pyVersions[v] != NULL; v++) {
#ifdef _TD_DARWIN_64
          snprintf(libPath, sizeof(libPath), "%s/libpython%s.dylib", dir, pyVersions[v]);
          udfdPythonLibHandle = taosLoadDllGlobal(libPath);
          if (udfdPythonLibHandle) {
            fnInfo("udf python: pre-loaded %s (from udfdLdLibPath)", libPath);
            return;
          }
#else
          snprintf(libPath, sizeof(libPath), "%s/libpython%s.so.1.0", dir, pyVersions[v]);
          udfdPythonLibHandle = taosLoadDllGlobal(libPath);
          if (udfdPythonLibHandle) {
            fnInfo("udf python: pre-loaded %s (from udfdLdLibPath)", libPath);
            return;
          }
          snprintf(libPath, sizeof(libPath), "%s/libpython%s.so", dir, pyVersions[v]);
          udfdPythonLibHandle = taosLoadDllGlobal(libPath);
          if (udfdPythonLibHandle) {
            fnInfo("udf python: pre-loaded %s (from udfdLdLibPath)", libPath);
            return;
          }
#endif
        }
      }
      dir = strtok_r(NULL, ":", &saveptr);
    }
  }

  for (int v = 0; pyVersions[v] != NULL; v++) {
    // Try PYTHONHOME first, then system library paths.
    if (hasPythonHome) {
#ifdef _TD_DARWIN_64
      snprintf(libPath, sizeof(libPath), "%s/lib/libpython%s.dylib", pythonHome, pyVersions[v]);
      udfdPythonLibHandle = taosLoadDllGlobal(libPath);
      if (udfdPythonLibHandle) {
        fnInfo("udf python: pre-loaded %s (from PYTHONHOME)", libPath);
        return;
      }
#else
      snprintf(libPath, sizeof(libPath), "%s/lib/libpython%s.so.1.0", pythonHome, pyVersions[v]);
      udfdPythonLibHandle = taosLoadDllGlobal(libPath);
      if (udfdPythonLibHandle) {
        fnInfo("udf python: pre-loaded %s (from PYTHONHOME)", libPath);
        return;
      }
      snprintf(libPath, sizeof(libPath), "%s/lib/libpython%s.so", pythonHome, pyVersions[v]);
      udfdPythonLibHandle = taosLoadDllGlobal(libPath);
      if (udfdPythonLibHandle) {
        fnInfo("udf python: pre-loaded %s (from PYTHONHOME)", libPath);
        return;
      }
#endif
    }

    // Try system library paths
#ifdef _TD_DARWIN_64
    snprintf(libPath, sizeof(libPath), "libpython%s.dylib", pyVersions[v]);
    udfdPythonLibHandle = taosLoadDllGlobal(libPath);
    if (udfdPythonLibHandle) {
      fnInfo("udf python: pre-loaded %s (from system path)", libPath);
      return;
    }
#else
    snprintf(libPath, sizeof(libPath), "libpython%s.so.1.0", pyVersions[v]);
    udfdPythonLibHandle = taosLoadDllGlobal(libPath);
    if (udfdPythonLibHandle) {
      fnInfo("udf python: pre-loaded %s (from system path)", libPath);
      return;
    }
    snprintf(libPath, sizeof(libPath), "libpython%s.so", pyVersions[v]);
    udfdPythonLibHandle = taosLoadDllGlobal(libPath);
    if (udfdPythonLibHandle) {
      fnInfo("udf python: pre-loaded %s (from system path)", libPath);
      return;
    }
#endif
  }

  fnError("udf python: FAILED to pre-load libpython3.XX runtime library. "
          "Python UDF will not work. "
          "Install python3 development package: "
          "apt install python3-dev (Debian/Ubuntu) or yum install python3-devel (RHEL/CentOS). "
      "Searched udfdLdLibPath='%s', PYTHONHOME='%s' and system library paths for Python 3.9-3.15.",
      tsUdfdLdLibPath[0] != '\0' ? tsUdfdLdLibPath : "(not set)",
      hasPythonHome ? pythonHome : "(not set)");
}
#endif  // !WINDOWS

#ifdef WINDOWS
// On Windows, the embedded Python DLL requires PYTHONHOME to locate the stdlib.
// If not set, try to infer it from python.exe in PATH.
// Set PYTHONHOME so the embedded interpreter finds its standard library.
// Strategy:
//   1. If PYTHONHOME is already set in the environment, honour it.
//   2. If the python3XX.dll found by SearchPathA lives next to a real Lib\
//      directory, use that directory (covers both the system install and the
//      PBS SDK extract).
//   3. Query the Windows registry (PythonCore\3.XX\InstallPath) for the
//      matching minor version  -  the registry always points to the real
//      install, bypassing the WindowsApps stub that SearchPathA/python.exe
//      sometimes picks up first.
//   4. Give up with a warning.
static void udfdEnsurePythonHome(const char *pythonDllPath, int pyMinor) {
  char pythonHome[PATH_MAX] = {0};
  if (taosGetEnv("PYTHONHOME", pythonHome, sizeof(pythonHome)) > 0) {
    fnInfo("udf python: PYTHONHOME=%s", pythonHome);
    return;
  }

  // -- Try the directory that contains the DLL found by SearchPathA --
  if (pythonDllPath != NULL && pythonDllPath[0] != '\0') {
    tstrncpy(pythonHome, pythonDllPath, PATH_MAX);
    char *lastSlash = strrchr(pythonHome, '\\');
    if (lastSlash == NULL) lastSlash = strrchr(pythonHome, '/');
    if (lastSlash != NULL) {
      *lastSlash = '\0';
      // Validate: a real Python tree has Lib\encodings under this dir
      char probe[PATH_MAX];
      snprintf(probe, sizeof(probe), "%s\\Lib\\encodings", pythonHome);
      if (taosCheckExistFile(probe)) {
        taosSetEnv("PYTHONHOME", pythonHome);
        fnInfo("udf python: PYTHONHOME inferred from DLL path: %s", pythonHome);
        return;
      }
    }
  }

  // -- Fall back to the Windows registry --
  if (pyMinor > 0) {
    char subKey[128];
    snprintf(subKey, sizeof(subKey),
             "SOFTWARE\\Python\\PythonCore\\3.%d\\InstallPath", pyMinor);
    HKEY hKey = NULL;
    // Try HKCU first (per-user install), then HKLM (system-wide)
    LONG rc = RegOpenKeyExA(HKEY_CURRENT_USER, subKey, 0, KEY_READ, &hKey);
    if (rc != ERROR_SUCCESS) {
      rc = RegOpenKeyExA(HKEY_LOCAL_MACHINE, subKey, 0, KEY_READ, &hKey);
    }
    if (rc == ERROR_SUCCESS && hKey != NULL) {
      DWORD size = sizeof(pythonHome);
      DWORD type = 0;
      rc = RegQueryValueExA(hKey, NULL, NULL, &type, (LPBYTE)pythonHome, &size);
      RegCloseKey(hKey);
      if (rc == ERROR_SUCCESS && type == REG_SZ && pythonHome[0] != '\0') {
        // Strip trailing backslash if present
        size_t len = strlen(pythonHome);
        if (len > 0 && (pythonHome[len - 1] == '\\' || pythonHome[len - 1] == '/')) {
          pythonHome[len - 1] = '\0';
        }
        taosSetEnv("PYTHONHOME", pythonHome);
        fnInfo("udf python: PYTHONHOME from registry: %s", pythonHome);
        return;
      }
    }
  }

  fnWarn("udf python: PYTHONHOME not set and could not be inferred. "
         "Python UDF may fail. Set PYTHONHOME to your Python installation directory.");
}
#endif  // WINDOWS

int32_t udfdInitializePythonPlugin(SUdfScriptPlugin *plugin) {
  TAOS_UDF_CHECK_PTR_RCODE(plugin);
  plugin->scriptType = TSDB_FUNC_SCRIPT_PYTHON;
#ifdef WINDOWS
  // Detect installed Python and derive PYTHONHOME, then load a single taospyudf.dll.
  {
    static const int minors[] = {15, 14, 13, 12, 11, 10, 9};
    bool             found = false;
    for (int i = 0; i < (int)(sizeof(minors) / sizeof(minors[0])); i++) {
      char dllName[64];
      snprintf(dllName, sizeof(dllName), "python3%d.dll", minors[i]);
      char path[PATH_MAX];
      if (SearchPathA(NULL, dllName, NULL, sizeof(path), path, NULL) > 0) {
        // Found python3XX.dll  ->  derive PYTHONHOME from its real location.
        udfdEnsurePythonHome(path, minors[i]);
        fnInfo("udf python: detected %s", dllName);
        found = true;
        break;
      }
    }
    if (!found) {
      fnError("udf python: no python3XX.dll (3.15-3.9) found in PATH. "
              "Install Python 3.10-3.15 and add it to PATH.");
      return TSDB_CODE_UDF_LOAD_UDF_FAILURE;
    }
    snprintf(plugin->libPath, PATH_MAX, "%s", "taospyudf.dll");
    fnInfo("udf python: single-library mode, plugin=%s", plugin->libPath);
  }
#elif defined(_TD_DARWIN_64)
  udfdPreloadPythonLibrary();
  snprintf(plugin->libPath, PATH_MAX, "%s", "libtaospyudf.dylib");
  fnInfo("udf python: single-library mode, plugin=%s", plugin->libPath);
#else
  udfdPreloadPythonLibrary();
  snprintf(plugin->libPath, PATH_MAX, "%s", "libtaospyudf.so");
  fnInfo("udf python: single-library mode, plugin=%s", plugin->libPath);
#endif
  plugin->libLoaded = false;
  const char *funcName[UDFD_MAX_PLUGIN_FUNCS] = {"pyOpen",         "pyClose",         "pyUdfInit",
                                                 "pyUdfDestroy",   "pyUdfScalarProc", "pyUdfAggStart",
                                                 "pyUdfAggFinish", "pyUdfAggProc",    "pyUdfAggMerge"};
  void      **funcs[UDFD_MAX_PLUGIN_FUNCS] = {
           (void **)&plugin->openFunc,         (void **)&plugin->closeFunc,         (void **)&plugin->udfInitFunc,
           (void **)&plugin->udfDestroyFunc,   (void **)&plugin->udfScalarProcFunc, (void **)&plugin->udfAggStartFunc,
           (void **)&plugin->udfAggFinishFunc, (void **)&plugin->udfAggProcFunc,    (void **)&plugin->udfAggMergeFunc};
  int32_t err = udfdLoadSharedLib(plugin->libPath, &plugin->lib, funcName, funcs, UDFD_MAX_PLUGIN_FUNCS);
  if (err != 0) {
    fnError("udf python: FAILED to load plugin library '%s'", plugin->libPath);
#ifdef WINDOWS
    fnError("udf python: possible causes: Python not in PATH / python3XX.dll not found / taospyudf.dll missing.");
#else
    fnError("udf python: possible causes: missing libpython3.XX.so (install python3-dev/python3-devel) or missing libtaospyudf.so/.dylib in loader path.");
#endif
    return err;
  }

  fnDebug("udf python: plugin symbols loaded. open=%p close=%p udfInit=%p udfDestroy=%p scalar=%p aggStart=%p aggProc=%p aggFinish=%p aggMerge=%p",
          (void *)plugin->openFunc, (void *)plugin->closeFunc, (void *)plugin->udfInitFunc,
          (void *)plugin->udfDestroyFunc, (void *)plugin->udfScalarProcFunc, (void *)plugin->udfAggStartFunc,
          (void *)plugin->udfAggProcFunc, (void *)plugin->udfAggFinishFunc, (void *)plugin->udfAggMergeFunc);

  if (plugin->openFunc) {
    int16_t lenPythonPath =
        strlen(tsUdfdLdLibPath) + strlen(global.udfDataDir) + 1 + 1;  // global.udfDataDir:tsUdfdLdLibPath
    char *pythonPath = taosMemoryMalloc(lenPythonPath);
    if(pythonPath == NULL) {
      uv_dlclose(&plugin->lib);
      return terrno;
    }
#ifdef WINDOWS
    snprintf(pythonPath, lenPythonPath, "%s;%s", global.udfDataDir, tsUdfdLdLibPath);
#else
    snprintf(pythonPath, lenPythonPath, "%s:%s", global.udfDataDir, tsUdfdLdLibPath);
#endif
    SScriptUdfEnvItem items[] = {{"PYTHONPATH", pythonPath}, {"LOGDIR", tsLogDir}};

    int64_t openStartMs = taosGetTimestampMs();
    fnDebug("udf python: calling plugin open, PYTHONPATH='%s', LOGDIR='%s'", pythonPath, tsLogDir);
    err = plugin->openFunc(items, 2);
    int64_t openCostMs = taosGetTimestampMs() - openStartMs;
    if (err == 0) {
      fnDebug("udf python: plugin open succeeded for %s, cost=%" PRId64 "ms", plugin->libPath, openCostMs);
    } else {
      fnError("udf python: plugin open failed for %s, err=%d, cost=%" PRId64
              "ms. check taospyudf.log under LOGDIR.",
              plugin->libPath, err, openCostMs);
    }
    taosMemoryFree(pythonPath);
  }
  if (err != 0) {
    fnError("udf script python plugin open func failed. error: %d", err);
    uv_dlclose(&plugin->lib);
    return err;
  }
  plugin->libLoaded = true;

  return 0;
}

void udfdDeinitCPlugin(SUdfScriptPlugin *plugin) {
  TAOS_UDF_CHECK_PTR_RVOID(plugin);
  if (plugin->closeFunc) {
    if (plugin->closeFunc() != 0) {
      fnError("udf script c plugin close func failed.line:%d", __LINE__);
    }
  }
  plugin->openFunc = NULL;
  plugin->closeFunc = NULL;
  plugin->udfInitFunc = NULL;
  plugin->udfDestroyFunc = NULL;
  plugin->udfScalarProcFunc = NULL;
  plugin->udfAggStartFunc = NULL;
  plugin->udfAggProcFunc = NULL;
  plugin->udfAggMergeFunc = NULL;
  plugin->udfAggFinishFunc = NULL;
  return;
}

void udfdDeinitPythonPlugin(SUdfScriptPlugin *plugin) {
  TAOS_UDF_CHECK_PTR_RVOID(plugin);
  if (plugin->closeFunc) {
    if (plugin->closeFunc() != 0) {
      fnError("udf script python plugin close func failed.line:%d", __LINE__);
    }
  }
  uv_dlclose(&plugin->lib);
  if (plugin->libLoaded) {
    plugin->libLoaded = false;
  }
  plugin->openFunc = NULL;
  plugin->closeFunc = NULL;
  plugin->udfInitFunc = NULL;
  plugin->udfDestroyFunc = NULL;
  plugin->udfScalarProcFunc = NULL;
  plugin->udfAggStartFunc = NULL;
  plugin->udfAggProcFunc = NULL;
  plugin->udfAggMergeFunc = NULL;
  plugin->udfAggFinishFunc = NULL;
}

int32_t udfdInitScriptPlugin(int8_t scriptType) {
  SUdfScriptPlugin *plugin = taosMemoryCalloc(1, sizeof(SUdfScriptPlugin));
  if (plugin == NULL) {
    return terrno;
  }
  int32_t err = 0;
  switch (scriptType) {
    case TSDB_FUNC_SCRIPT_BIN_LIB:
      err = udfdInitializeCPlugin(plugin);
      if (err != 0) {
        fnError("udf script c plugin init failed. error: %d", err);
        taosMemoryFree(plugin);
        return err;
      }
      break;
    case TSDB_FUNC_SCRIPT_PYTHON: {
      err = udfdInitializePythonPlugin(plugin);
      if (err != 0) {
        fnError("udf script python plugin init failed. error: %d", err);
        taosMemoryFree(plugin);
        return err;
      }
      break;
    }
    default:
      fnError("udf script type %d not supported", scriptType);
      taosMemoryFree(plugin);
      return TSDB_CODE_UDF_SCRIPT_NOT_SUPPORTED;
  }

  global.scriptPlugins[scriptType] = plugin;
  return TSDB_CODE_SUCCESS;
}

void udfdDeinitScriptPlugins() {
  SUdfScriptPlugin *plugin = NULL;
  plugin = global.scriptPlugins[TSDB_FUNC_SCRIPT_PYTHON];
  if (plugin != NULL) {
    udfdDeinitPythonPlugin(plugin);
    taosMemoryFree(plugin);
    global.scriptPlugins[TSDB_FUNC_SCRIPT_PYTHON] = NULL;
  }

  plugin = global.scriptPlugins[TSDB_FUNC_SCRIPT_BIN_LIB];
  if (plugin != NULL) {
    udfdDeinitCPlugin(plugin);
    taosMemoryFree(plugin);
    global.scriptPlugins[TSDB_FUNC_SCRIPT_BIN_LIB] = NULL;
  }
  return;
}

static int32_t udfdEncodeErrorResponse(SUvUdfWork *uvUdf, const SUdfRequest *request, int32_t code) {
  if (uvUdf == NULL || request == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (request->type < UDF_TASK_SETUP || request->type > UDF_TASK_TEARDOWN ||
      (request->type == UDF_TASK_CALL &&
       (request->call.callType < TSDB_UDF_CALL_AGG_INIT ||
        request->call.callType > TSDB_UDF_CALL_SCALA_PROC ||
        request->call.callType == TSDB_UDF_CALL_AGG_MERGE))) {
    return TSDB_CODE_UDF_INVALID_INPUT;
  }
  SUdfResponse response = {.seqNum = request->seqNum, .type = request->type, .code = code};
  response.callRsp.callType = request->call.callType;

  int32_t len = encodeUdfResponse(NULL, &response);
  if (len <= 0) {
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
  response.msgLen = len;

  void *bufBegin = taosMemoryMalloc(len);
  if (bufBegin == NULL) {
    return terrno;
  }
  void *buf = bufBegin;
  if (encodeUdfResponse(&buf, &response) < 0) {
    taosMemoryFree(bufBegin);
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
  uvUdf->output = uv_buf_init(bufBegin, len);
  return TSDB_CODE_SUCCESS;
}

void udfdProcessRequest(uv_work_t *req) {
  TAOS_UDF_CHECK_PTR_RVOID(req);
  SUvUdfWork *uvUdf = (SUvUdfWork *)(req->data);
  if (uvUdf == NULL) {
    fnError("udf work is NULL");
    return;
  }
  SUdfRequest request = {0};
  int32_t code = decodeUdfRequestBounded(uvUdf->input.base, (int32_t)uvUdf->input.len, &request);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFreeClear(uvUdf->input.base);
    int32_t responseCode = udfdEncodeErrorResponse(uvUdf, &request, TSDB_CODE_UDF_INVALID_INPUT);
    fnError("udf request decode failed, code:%s, response:%s", tstrerror(code), tstrerror(responseCode));
    return;
  }

  switch (request.type) {
    case UDF_TASK_SETUP: {
      udfdProcessSetupRequest(uvUdf, &request);
      break;
    }

    case UDF_TASK_CALL: {
      udfdProcessCallRequest(uvUdf, &request);
      break;
    }
    case UDF_TASK_TEARDOWN: {
      udfdProcessTeardownRequest(uvUdf, &request);
      break;
    }
    default: {
      break;
    }
  }
}

static void convertUdf2UdfInfo(SUdf *udf, SScriptUdfInfo *udfInfo) {
  udfInfo->bufSize = udf->bufSize;
  if (udf->funcType == TSDB_FUNC_TYPE_AGGREGATE) {
    udfInfo->funcType = UDF_FUNC_TYPE_AGG;
  } else if (udf->funcType == TSDB_FUNC_TYPE_SCALAR) {
    udfInfo->funcType = UDF_FUNC_TYPE_SCALAR;
  }
  udfInfo->name = udf->name;
  udfInfo->version = udf->version;
  udfInfo->createdTime = udf->createdTime;
  udfInfo->outputLen = udf->outputLen;
  udfInfo->outputType = udf->outputType;
  udfInfo->path = udf->path;
  udfInfo->scriptType = udf->scriptType;
}

static int32_t udfdInitUdf(char *udfName, SUdf *udf) {
  TAOS_UDF_CHECK_PTR_RCODE(udfName, udf);
  int32_t err = 0;
  fnDebug("udf init begin. name=%s", udfName);
  err = udfdFillUdfInfoFromMNode(global.clientRpc, udfName, udf);
  if (err != 0) {
    fnError("cannot retrieve udf from mnode. udf name %s", udfName);
    return TSDB_CODE_UDF_LOAD_UDF_FAILURE;
  }
    fnDebug("udf init metadata. name=%s version=%d created=%" PRIx64 " scriptType=%d funcType=%d path=%s outType=%d outLen=%d bufSize=%d",
      udf->name, udf->version, udf->createdTime, udf->scriptType, udf->funcType, udf->path,
      udf->outputType, udf->outputLen, udf->bufSize);
  if (udf->scriptType > UDFD_MAX_SCRIPT_TYPE) {
    fnError("udf name %s script type %d not supported", udfName, udf->scriptType);
    return TSDB_CODE_UDF_SCRIPT_NOT_SUPPORTED;
  }

  uv_mutex_lock(&global.scriptPluginsMutex);
  SUdfScriptPlugin *scriptPlugin = global.scriptPlugins[udf->scriptType];
  if (scriptPlugin == NULL) {
    err = udfdInitScriptPlugin(udf->scriptType);
    if (err != 0) {
      fnError("udf name %s init script plugin failed. error %d", udfName, err);
      uv_mutex_unlock(&global.scriptPluginsMutex);
      return err;
    }
  }
  udf->scriptPlugin = global.scriptPlugins[udf->scriptType];
  uv_mutex_unlock(&global.scriptPluginsMutex);
  if (udf->scriptPlugin == NULL || udf->scriptPlugin->udfInitFunc == NULL ||
      udf->scriptPlugin->udfDestroyFunc == NULL ||
      (udf->funcType == TSDB_FUNC_TYPE_SCALAR && udf->scriptPlugin->udfScalarProcFunc == NULL) ||
      (udf->funcType == TSDB_FUNC_TYPE_AGGREGATE &&
       (udf->scriptPlugin->udfAggStartFunc == NULL || udf->scriptPlugin->udfAggProcFunc == NULL ||
        udf->scriptPlugin->udfAggFinishFunc == NULL)) ||
      (udf->funcType != TSDB_FUNC_TYPE_SCALAR && udf->funcType != TSDB_FUNC_TYPE_AGGREGATE)) {
    fnError("udf name %s plugin does not implement function type %d", udfName, udf->funcType);
    return TSDB_CODE_UDF_LOAD_UDF_FAILURE;
  }

  SScriptUdfInfo info = {0};
  convertUdf2UdfInfo(udf, &info);
    fnDebug("udf init call script plugin udfInitFunc. name=%s scriptType=%d udfPath=%s", info.name, info.scriptType,
      info.path);
  err = udf->scriptPlugin->udfInitFunc(&info, &udf->scriptUdfCtx);
  if (err != 0) {
    fnError("udf name %s init failed. error %d", udfName, err);
    return err;
  }

  fnInfo("udf init succeeded. name %s type %d context %p", udf->name, udf->scriptType, (void *)udf->scriptUdfCtx);
  return 0;
}

int32_t udfdNewUdf(SUdf **pUdf, const char *udfName) {
  TAOS_UDF_CHECK_PTR_RCODE(pUdf, udfName);
  SUdf *udfNew = taosMemoryCalloc(1, sizeof(SUdf));
  if (NULL == udfNew) {
    return terrno;
  }
  udfNew->refCount = 1;
  udfNew->lastFetchTime = taosGetTimestampMs();
  tstrncpy(udfNew->name, udfName, TSDB_FUNC_NAME_LEN);

  udfNew->state = UDF_STATE_INIT;
  if (uv_mutex_init(&udfNew->lock) != 0) return TSDB_CODE_UDF_UV_EXEC_FAILURE;
  if (uv_cond_init(&udfNew->condReady) != 0) return TSDB_CODE_UDF_UV_EXEC_FAILURE;

  udfNew->resident = false;
  udfNew->expired = false;
  for (int32_t i = 0; i < taosArrayGetSize(global.residentFuncs); ++i) {
    char *funcName = taosArrayGet(global.residentFuncs, i);
    if (strcmp(udfName, funcName) == 0) {
      udfNew->resident = true;
      break;
    }
  }
  *pUdf =  udfNew;

  fnTrace("udf new succeeded. name %s(%p)", udfNew->name, udfNew);

  return 0;
}

void udfdFreeUdf(void *pData) {
  SUdf *pSudf = (SUdf *)pData;
  if (pSudf == NULL) {
    return;
  }

  if (pSudf->scriptPlugin != NULL && pSudf->scriptPlugin->udfDestroyFunc != NULL) {
    if(pSudf->scriptPlugin->udfDestroyFunc(pSudf->scriptUdfCtx) != 0) {
      fnError("udfdFreeUdf: udfd destroy udf %s failed", pSudf->name);
    }
  }

  uv_mutex_destroy(&pSudf->lock);
  uv_cond_destroy(&pSudf->condReady);

  fnTrace("udf free succeeded. name %s(%p)", pSudf->name, pSudf);

  taosMemoryFree(pSudf);
}

static void udfdReleaseUdf(SUdf *udf) {
  bool freeUdf = false;
  uv_mutex_lock(&global.udfsMutex);
  if (udf->refCount > 0) {
    --udf->refCount;
  }
  if (udf->refCount == 0 && (!udf->resident || udf->expired)) {
    SUdf **pCurrent = taosHashGet(global.udfsHash, udf->name, strlen(udf->name));
    if (pCurrent != NULL && *pCurrent == udf) {
      int32_t code = taosHashRemove(global.udfsHash, udf->name, strlen(udf->name));
      if (code != TSDB_CODE_SUCCESS) {
        fnError("failed to remove udf %s while releasing it: %s", udf->name, tstrerror(code));
      }
    }
    freeUdf = true;
  }
  uv_mutex_unlock(&global.udfsMutex);
  if (freeUdf) {
    udfdFreeUdf(udf);
  }
}

static int32_t udfdRegisterHandle(volatile int64_t *pConnId, SUdf *udf, SUdfcFuncHandle **ppHandle) {
  if (pConnId == NULL || udf == NULL || ppHandle == NULL) {
    return TSDB_CODE_UDF_INVALID_INPUT;
  }
  SUdfcFuncHandle *handle = taosMemoryCalloc(1, sizeof(SUdfcFuncHandle));
  if (handle == NULL) {
    return terrno;
  }

  uv_mutex_lock(&global.handlesMutex);
  int64_t connId = atomic_load_64(pConnId);
  if (connId <= 0) {
    uv_mutex_unlock(&global.handlesMutex);
    taosMemoryFree(handle);
    return TSDB_CODE_UDF_INVALID_INPUT;
  }
  do {
    handle->id = ++global.nextHandleId;
    if (handle->id <= 0) {
      global.nextHandleId = 1;
      handle->id = 1;
    }
  } while (taosHashGet(global.handlesHash, &handle->id, sizeof(handle->id)) != NULL);
  handle->ownerConnId = connId;
  // The hash owns one reference and this setup request owns the other. The
  // request releases its reference before returning; teardown or pipe close
  // removes the hash entry and releases the persistent reference.
  handle->refCount = 2;
  handle->udf = udf;
  int32_t code = taosHashPut(global.handlesHash, &handle->id, sizeof(handle->id), &handle, POINTER_BYTES);
  int32_t indexCode = TSDB_CODE_SUCCESS;
  if (code == TSDB_CODE_SUCCESS) {
    SUdfcFuncHandle **ppHead = taosHashGet(global.connHandlesHash, &connId, sizeof(connId));
    if (ppHead != NULL) {
      handle->ownerNext = *ppHead;
      *ppHead = handle;
    } else {
      code = taosHashPut(global.connHandlesHash, &connId, sizeof(connId), &handle, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        indexCode = code;
        TAOS_CHECK_GOTO(taosHashRemove(global.handlesHash, &handle->id, sizeof(handle->id)), NULL,
                        _rollback_failed);
        code = indexCode;
      }
    }
  }
  uv_mutex_unlock(&global.handlesMutex);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(handle);
    return code;
  }
  *ppHandle = handle;
  return TSDB_CODE_SUCCESS;

_rollback_failed:
  uv_mutex_unlock(&global.handlesMutex);
  fnError("failed to roll back udf handle registration: %s", tstrerror(code));
  *ppHandle = handle;
  return indexCode;
}

static SUdfcFuncHandle *udfdAcquireHandle(int64_t connId, int64_t id) {
  if (connId <= 0 || id <= 0) {
    return NULL;
  }
  uv_mutex_lock(&global.handlesMutex);
  SUdfcFuncHandle **ppHandle = taosHashGet(global.handlesHash, &id, sizeof(id));
  SUdfcFuncHandle  *handle = ppHandle == NULL ? NULL : *ppHandle;
  if (handle != NULL && handle->ownerConnId == connId) {
    ++handle->refCount;
  } else {
    handle = NULL;
  }
  uv_mutex_unlock(&global.handlesMutex);
  return handle;
}

static void udfdReleaseHandle(SUdfcFuncHandle *handle) {
  if (handle == NULL) {
    return;
  }
  bool freeHandle = false;
  uv_mutex_lock(&global.handlesMutex);
  if (handle->refCount > 0) {
    --handle->refCount;
  }
  freeHandle = handle->refCount == 0;
  uv_mutex_unlock(&global.handlesMutex);
  if (freeHandle) {
    udfdReleaseUdf(handle->udf);
    taosMemoryFree(handle);
  }
}

static SUdfcFuncHandle *udfdRemoveHandle(int64_t connId, int64_t id) {
  if (connId < 0 || id <= 0) {
    return NULL;
  }
  uv_mutex_lock(&global.handlesMutex);
  int32_t code = TSDB_CODE_SUCCESS;
  SUdfcFuncHandle **ppHandle = taosHashGet(global.handlesHash, &id, sizeof(id));
  SUdfcFuncHandle  *handle = ppHandle == NULL ? NULL : *ppHandle;
  if (handle == NULL || (connId != 0 && handle->ownerConnId != connId) ||
      taosHashRemove(global.handlesHash, &id, sizeof(id)) != TSDB_CODE_SUCCESS) {
    handle = NULL;
  } else {
    SUdfcFuncHandle **ppHead = taosHashGet(global.connHandlesHash, &handle->ownerConnId,
                                           sizeof(handle->ownerConnId));
    if (ppHead != NULL) {
      SUdfcFuncHandle **ppCurrent = ppHead;
      while (*ppCurrent != NULL && *ppCurrent != handle) {
        ppCurrent = &(*ppCurrent)->ownerNext;
      }
      if (*ppCurrent == handle) {
        *ppCurrent = handle->ownerNext;
        if (*ppHead == NULL) {
          TAOS_CHECK_GOTO(taosHashRemove(global.connHandlesHash, &handle->ownerConnId,
                                         sizeof(handle->ownerConnId)), NULL, _index_error);
        }
      }
    }
  }
  uv_mutex_unlock(&global.handlesMutex);
  return handle;

_index_error:
  fnError("failed to remove empty udf connection index: %s", tstrerror(code));
  uv_mutex_unlock(&global.handlesMutex);
  return handle;
}

static SUdfcFuncHandle *udfdDetachConnectionHandles(int64_t connId) {
  if (global.handlesHash == NULL) {
    return NULL;
  }
  if (connId > 0) {
    uv_mutex_lock(&global.handlesMutex);
    int32_t code = TSDB_CODE_SUCCESS;
    SUdfcFuncHandle **ppHead = taosHashGet(global.connHandlesHash, &connId, sizeof(connId));
    SUdfcFuncHandle *matched = ppHead == NULL ? NULL : *ppHead;
    if (matched != NULL) {
      TAOS_CHECK_GOTO(taosHashRemove(global.connHandlesHash, &connId, sizeof(connId)), NULL, _index_error);
    }
    SUdfcFuncHandle *handles = NULL;
    while (matched != NULL) {
      SUdfcFuncHandle *handle = matched;
      matched = handle->ownerNext;
      int32_t code = taosHashRemove(global.handlesHash, &handle->id, sizeof(handle->id));
      if (code == TSDB_CODE_SUCCESS) {
        handle->next = handles;
        handles = handle;
      } else {
        fnError("failed to detach udf handle: %s", tstrerror(code));
      }
    }
    uv_mutex_unlock(&global.handlesMutex);
    return handles;

_index_error:
    fnError("failed to detach udf connection index: %s", tstrerror(code));
    uv_mutex_unlock(&global.handlesMutex);
    return NULL;
  }
  SUdfcFuncHandle *matched = NULL;
  SUdfcFuncHandle *handles = NULL;
  uv_mutex_lock(&global.handlesMutex);
  SUdfcFuncHandle **ppHandle = taosHashIterate(global.handlesHash, NULL);
  while (ppHandle != NULL) {
    SUdfcFuncHandle *handle = *ppHandle;
    if (connId == 0 || handle->ownerConnId == connId) {
      handle->next = matched;
      matched = handle;
    }
    ppHandle = taosHashIterate(global.handlesHash, ppHandle);
  }
  while (matched != NULL) {
    SUdfcFuncHandle *handle = matched;
    matched = handle->next;
    int32_t code = taosHashRemove(global.handlesHash, &handle->id, sizeof(handle->id));
    if (code == TSDB_CODE_SUCCESS) {
      handle->next = handles;
      handles = handle;
    } else {
      fnError("failed to detach udf handle: %s", tstrerror(code));
    }
  }
  taosHashClear(global.connHandlesHash);
  uv_mutex_unlock(&global.handlesMutex);
  return handles;
}

static void udfdReleaseConnectionHandles(SUdfcFuncHandle *handles) {
  while (handles != NULL) {
    SUdfcFuncHandle *next = handles->next;
    udfdReleaseHandle(handles);
    handles = next;
  }
}

static void udfdRemoveConnectionHandles(int64_t connId) {
  udfdReleaseConnectionHandles(udfdDetachConnectionHandles(connId));
}

int32_t udfdGetOrCreateUdf(SUdf **ppUdf, const char *udfName) {
  TAOS_UDF_CHECK_PTR_RCODE(ppUdf, udfName);
  uv_mutex_lock(&global.udfsMutex);
  SUdf   *expiredUdf = NULL;
  SUdf  **pUdfHash = taosHashGet(global.udfsHash, udfName, strlen(udfName));
  int64_t currTime = taosGetTimestampMs();
  bool    expired = false;
  if (pUdfHash) {
    expired = currTime - (*pUdfHash)->lastFetchTime > 10 * 1000;  // 10s
    if (!expired) {
      ++(*pUdfHash)->refCount;
      *ppUdf = *pUdfHash;
      uv_mutex_unlock(&global.udfsMutex);
      fnInfo("udfd reuse existing udf. udf  %s udf version %d, udf created time %" PRIx64, (*ppUdf)->name, (*ppUdf)->version,
             (*ppUdf)->createdTime);
      return 0;
    } else {
      SUdf *oldUdf = *pUdfHash;
      oldUdf->expired = true;
      fnInfo("udfd expired, check for new version. existing udf %s udf version %d, udf created time %" PRIx64,
             oldUdf->name, oldUdf->version, oldUdf->createdTime);
      if(taosHashRemove(global.udfsHash, udfName, strlen(udfName)) != 0) {
        fnError("udfdGetOrCreateUdf: udfd remove udf %s failed", udfName);
      } else if (oldUdf->refCount == 0) {
        expiredUdf = oldUdf;
      }
    }
  }

  int32_t code = udfdNewUdf(ppUdf, udfName);
  if(code != 0) {
    uv_mutex_unlock(&global.udfsMutex);
    udfdFreeUdf(expiredUdf);
    return code;
  }

  if ((code = taosHashPut(global.udfsHash, udfName, strlen(udfName), ppUdf, POINTER_BYTES)) != 0) {
    uv_mutex_unlock(&global.udfsMutex);
    udfdFreeUdf(expiredUdf);
    return code;
  }
  uv_mutex_unlock(&global.udfsMutex);
  udfdFreeUdf(expiredUdf);

  return 0;
}

void udfdProcessSetupRequest(SUvUdfWork *uvUdf, SUdfRequest *request) {
  TAOS_UDF_CHECK_PTR_RVOID(uvUdf, request);
  // TODO: tracable id from client. connect, setup, call, teardown
  fnDebug("setup request. seq num: %" PRId64 ", udf name: %s", request->seqNum, request->setup.udfName);

  SUdfSetupRequest *setup = &request->setup;
  int32_t           code = TSDB_CODE_SUCCESS;
  SUdf *udf = NULL;
  SUdfcFuncHandle *handle = NULL;

  code = udfdGetOrCreateUdf(&udf, setup->udfName);
  if(code != 0) {
    fnError("udfdGetOrCreateUdf failed. udf name %s", setup->udfName);
    goto _send;
  }
  fnDebug("setup request got udf object. name=%s ptr=%p refCount=%d state=%d", udf->name, (void*)udf, udf->refCount,
          udf->state);
  uv_mutex_lock(&udf->lock);
  if (udf->state == UDF_STATE_INIT) {
    fnDebug("setup request init udf now. name=%s", udf->name);
    udf->state = UDF_STATE_LOADING;
    code = udfdInitUdf(setup->udfName, udf);
    if (code == 0) {
      udf->state = UDF_STATE_READY;
      udf->loadCode = TSDB_CODE_SUCCESS;
      fnDebug("setup request init udf done. name=%s state=READY", udf->name);
    } else {
      udf->state = UDF_STATE_INIT;
      udf->loadCode = code;
      udf->expired = true;
      fnError("setup request init udf failed. name=%s code=%d", udf->name, code);
    }
    uv_cond_broadcast(&udf->condReady);
    uv_mutex_unlock(&udf->lock);
  } else {
    fnDebug("setup request wait for udf loading. name=%s state=%d", udf->name, udf->state);
    while (udf->state == UDF_STATE_LOADING) {
      uv_cond_wait(&udf->condReady, &udf->lock);
    }
    if (udf->state != UDF_STATE_READY) {
      code = udf->loadCode != TSDB_CODE_SUCCESS ? udf->loadCode : TSDB_CODE_UDF_LOAD_UDF_FAILURE;
    }
    fnDebug("setup request wait done. name=%s state=%d", udf->name, udf->state);
    uv_mutex_unlock(&udf->lock);
  }

  if (!code) {
    code = udfdRegisterHandle(&uvUdf->connId, udf, &handle);
  }

_send:
  ;
  SUdfResponse rsp = {0};
  rsp.seqNum = request->seqNum;
  rsp.type = request->type;
  rsp.code = (code != 0) ? TSDB_CODE_UDF_FUNC_EXEC_FAILURE : 0;
  if (code == TSDB_CODE_SUCCESS) {
    rsp.setupRsp.udfHandle = handle->id;
    rsp.setupRsp.outputType = udf->outputType;
    rsp.setupRsp.bytes = udf->outputLen;
    rsp.setupRsp.bufSize = udf->bufSize;
  }

  int32_t len = encodeUdfResponse(NULL, &rsp);
  if(len < 0) {
    fnError("udfdProcessSetupRequest: encode udf response failed. len %d", len);
    code = terrno;
    goto _exit;
  }
  rsp.msgLen = len;
  void *bufBegin = taosMemoryMalloc(len);
  if(bufBegin == NULL) {
    fnError("udfdProcessSetupRequest: malloc failed. len %d", len);
    code = terrno;
    goto _exit;
  }

  void *buf = bufBegin;
  if(encodeUdfResponse(&buf, &rsp) < 0) {
    fnError("udfdProcessSetupRequest: encode udf response failed. len %d", len);
    taosMemoryFree(bufBegin);
    code = terrno;
    goto _exit;
  }
  
  uvUdf->output = uv_buf_init(bufBegin, len);

  taosMemoryFreeClear(uvUdf->input.base);

_exit:
  if (code) {
    if (handle != NULL) {
      SUdfcFuncHandle *removed = udfdRemoveHandle(handle->ownerConnId, handle->id);
      udfdReleaseHandle(removed);
    } else if (udf != NULL) {
      udfdReleaseUdf(udf);
    }
  }
  udfdReleaseHandle(handle);
}

static int32_t checkUDFScalaResult(SSDataBlock *block, SUdfColumn *output) {
  if (tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER) {
    return TSDB_CODE_SUCCESS;
  }
  if (output->colData.numOfRows != block->info.rows) {
    fnError("udf scala result num of rows %d not equal to input rows %" PRId64, output->colData.numOfRows, block->info.rows);
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }

  if (tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_BYROW) {
    for (int32_t i = 0; i < output->colData.numOfRows; ++i) {
      if (!udfColDataIsNull(output, i)) {
        if (IS_VAR_DATA_TYPE(output->colMeta.type)) {
          TAOS_UDF_CHECK_CONDITION(output->colData.varLenCol.payload != NULL, TSDB_CODE_UDF_FUNC_EXEC_FAILURE);
          TAOS_UDF_CHECK_CONDITION(output->colData.varLenCol.varOffsets[i] >= 0 &&
                                       output->colData.varLenCol.varOffsets[i] < output->colData.varLenCol.payloadLen,
                                   TSDB_CODE_UDF_FUNC_EXEC_FAILURE);
        } else {
          TAOS_UDF_CHECK_CONDITION(
              output->colMeta.bytes * output->colData.numOfRows <= output->colData.fixLenCol.dataLen,
              TSDB_CODE_UDF_FUNC_EXEC_FAILURE);
          break;
        }
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t checkUDFAggResult(SSDataBlock *block, SUdfInterBuf *output) {
  if (tsSafetyCheckLevel == TSDB_SAFETY_CHECK_LEVELL_NEVER) {
    return TSDB_CODE_SUCCESS;
  }
  if (output->numOfResult != 1 && output->numOfResult != 0) {
    fnError("udf agg result num of rows %d not equal to 1", output->numOfResult);
    return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  }
  TAOS_UDF_CHECK_CONDITION(output->buf != NULL, TSDB_CODE_UDF_FUNC_EXEC_FAILURE);
  TAOS_UDF_CHECK_CONDITION(output->bufLen > 0, TSDB_CODE_UDF_FUNC_EXEC_FAILURE);
  return TSDB_CODE_SUCCESS;
}

void udfdProcessCallRequest(SUvUdfWork *uvUdf, SUdfRequest *request) {
  TAOS_UDF_CHECK_PTR_RVOID(uvUdf, request);
  SUdfCallRequest *call = &request->call;
  fnDebug("call request. call type %d, handle: %" PRIx64 ", seq num %" PRId64, call->callType, call->udfHandle,
          request->seqNum);
  SUdfcFuncHandle  *handle = udfdAcquireHandle(atomic_load_64(&uvUdf->connId), call->udfHandle);
  SUdf             *udf = handle == NULL ? NULL : handle->udf;
  SUdfResponse      response = {0};
  SUdfResponse     *rsp = &response;
  SUdfCallResponse *subRsp = &rsp->callRsp;

  int32_t code = handle == NULL ? TSDB_CODE_UDF_INVALID_INPUT : TSDB_CODE_SUCCESS;
  switch (code == TSDB_CODE_SUCCESS ? call->callType : -1) {
    case TSDB_UDF_CALL_SCALA_PROC: {
      SUdfColumn output = {0};
      output.colMeta.bytes = udf->outputLen;
      output.colMeta.type = udf->outputType;
      output.colMeta.precision = 0;
      output.colMeta.scale = 0;
      if (udfColEnsureCapacity(&output, call->block.info.rows) == TSDB_CODE_SUCCESS) {
        SUdfDataBlock input = {0};
        code = convertDataBlockToUdfDataBlock(&call->block, &input);
        if (code == TSDB_CODE_SUCCESS) code = udf->scriptPlugin->udfScalarProcFunc(&input, &output, udf->scriptUdfCtx);
        freeUdfDataDataBlock(&input);
        if (code == TSDB_CODE_SUCCESS) code = checkUDFScalaResult(&call->block, &output);
        if (code == TSDB_CODE_SUCCESS) code = convertUdfColumnToDataBlock(&output, &response.callRsp.resultData);
      }
      freeUdfColumn(&output);
      break;
    }
    case TSDB_UDF_CALL_AGG_INIT: {
      SUdfInterBuf outBuf = {.buf = taosMemoryMalloc(udf->bufSize), .bufLen = udf->bufSize, .numOfResult = 0};
      if (outBuf.buf != NULL) {
        code = udf->scriptPlugin->udfAggStartFunc(&outBuf, udf->scriptUdfCtx);
      } else {
        code = terrno;
      }
      subRsp->resultBuf = outBuf;
      break;
    }
    case TSDB_UDF_CALL_AGG_PROC: {
      SUdfDataBlock input = {0};
      if (convertDataBlockToUdfDataBlock(&call->block, &input) == TSDB_CODE_SUCCESS) {
        SUdfInterBuf outBuf = {.buf = taosMemoryMalloc(udf->bufSize), .bufLen = udf->bufSize, .numOfResult = 0};
        if (outBuf.buf != NULL) {
          code = udf->scriptPlugin->udfAggProcFunc(&input, &call->interBuf, &outBuf, udf->scriptUdfCtx);
          freeUdfInterBuf(&call->interBuf);
          if (code == TSDB_CODE_SUCCESS) code = checkUDFAggResult(&call->block, &outBuf);
          subRsp->resultBuf = outBuf;
        } else {
          code = terrno;
        }
      }
      freeUdfDataDataBlock(&input);

      break;
    }
    // case TSDB_UDF_CALL_AGG_MERGE: {
    //   SUdfInterBuf outBuf = {.buf = taosMemoryMalloc(udf->bufSize), .bufLen = udf->bufSize, .numOfResult = 0};
    //   if (outBuf.buf != NULL) {
    //     code = udf->scriptPlugin->udfAggMergeFunc(&call->interBuf, &call->interBuf2, &outBuf, udf->scriptUdfCtx);
    //     freeUdfInterBuf(&call->interBuf);
    //     freeUdfInterBuf(&call->interBuf2);
    //     subRsp->resultBuf = outBuf;
    //   } else {
    //     code = terrno;
    //   }
    // 
    //   break;
    // }
    case TSDB_UDF_CALL_AGG_FIN: {
      SUdfInterBuf outBuf = {.buf = taosMemoryMalloc(udf->bufSize), .bufLen = udf->bufSize, .numOfResult = 0};
      if (outBuf.buf != NULL) {
        code = udf->scriptPlugin->udfAggFinishFunc(&call->interBuf, &outBuf, udf->scriptUdfCtx);
        freeUdfInterBuf(&call->interBuf);
        subRsp->resultBuf = outBuf;
      } else {
        code = terrno;
      }

      break;
    }
    default:
      if (code == TSDB_CODE_SUCCESS) {
        code = TSDB_CODE_UDF_INVALID_INPUT;
      }
      break;
  }

  rsp->seqNum = request->seqNum;
  rsp->type = request->type;
  rsp->code = (code != 0) ? TSDB_CODE_UDF_FUNC_EXEC_FAILURE : 0;
  subRsp->callType = call->callType;

  int32_t len = encodeUdfResponse(NULL, rsp);
  if(len < 0) {
    fnError("udfdProcessCallRequest: encode udf response failed. len %d", len);
    goto _exit;
  }
  rsp->msgLen = len;
  void *bufBegin = taosMemoryMalloc(len);
  if (bufBegin == NULL) {
    fnError("udfdProcessCallRequest: malloc failed. len %d", len);
    goto _exit;
  }
  void *buf = bufBegin;
  if(encodeUdfResponse(&buf, rsp) < 0) {
    fnError("udfdProcessCallRequest: encode udf response failed. len %d", len);
    taosMemoryFree(bufBegin);
    goto _exit;
  }

  uvUdf->output = uv_buf_init(bufBegin, len);

_exit:
  switch (call->callType) {
    case TSDB_UDF_CALL_SCALA_PROC: {
      blockDataFreeRes(&call->block);
      blockDataFreeRes(&subRsp->resultData);
      break;
    }
    case TSDB_UDF_CALL_AGG_INIT: {
      freeUdfInterBuf(&subRsp->resultBuf);
      break;
    }
    case TSDB_UDF_CALL_AGG_PROC: {
      blockDataFreeRes(&call->block);
      freeUdfInterBuf(&subRsp->resultBuf);
      break;
    }
    // case TSDB_UDF_CALL_AGG_MERGE: {
    //   freeUdfInterBuf(&subRsp->resultBuf);
    //   break;
    // }
    case TSDB_UDF_CALL_AGG_FIN: {
      freeUdfInterBuf(&subRsp->resultBuf);
      break;
    }
    default:
      break;
  }

  freeUdfInterBuf(&call->interBuf);
  taosMemoryFreeClear(uvUdf->input.base);
  udfdReleaseHandle(handle);
  return;
}

void udfdProcessTeardownRequest(SUvUdfWork *uvUdf, SUdfRequest *request) {
  TAOS_UDF_CHECK_PTR_RVOID(uvUdf, request);
  SUdfTeardownRequest *teardown = &request->teardown;
  fnDebug("teardown. seq number: %" PRId64 ", handle:%" PRIx64, request->seqNum, teardown->udfHandle);
  SUdfcFuncHandle *handle = udfdRemoveHandle(atomic_load_64(&uvUdf->connId), teardown->udfHandle);
  int32_t          code = handle == NULL ? TSDB_CODE_UDF_INVALID_INPUT : TSDB_CODE_SUCCESS;
  udfdReleaseHandle(handle);

  SUdfResponse  response = {0};
  SUdfResponse *rsp = &response;
  rsp->seqNum = request->seqNum;
  rsp->type = request->type;
  rsp->code = code == TSDB_CODE_SUCCESS ? TSDB_CODE_SUCCESS : TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
  int32_t len = encodeUdfResponse(NULL, rsp);
  if (len < 0) {
    fnError("udfdProcessTeardownRequest: encode udf response failed. len %d", len);
    return;
  }
  rsp->msgLen = len;
  void *bufBegin = taosMemoryMalloc(len);
  if(bufBegin == NULL) {
    fnError("udfdProcessTeardownRequest: malloc failed. len %d", len);
    return;
  }
  void *buf = bufBegin;
  if (encodeUdfResponse(&buf, rsp) < 0) {
    fnError("udfdProcessTeardownRequest: encode udf response failed. len %d", len);
    taosMemoryFree(bufBegin);
    return;
  }
  uvUdf->output = uv_buf_init(bufBegin, len);

  taosMemoryFree(uvUdf->input.base);
  return;
}

void udfdGetFuncBodyPath(const SUdf *udf, char *path) {
  TAOS_UDF_CHECK_PTR_RVOID(udf, path);
  if (udf->scriptType == TSDB_FUNC_SCRIPT_BIN_LIB) {
#ifdef WINDOWS
    snprintf(path, PATH_MAX, "%s" TD_DIRSEP "%s_%d_%" PRIx64 ".dll", global.udfDataDir, udf->name, udf->version,
             udf->createdTime);
#else
    snprintf(path, PATH_MAX, "%s" TD_DIRSEP "lib%s_%d_%" PRIx64 ".so", global.udfDataDir, udf->name, udf->version,
             udf->createdTime);
#endif
  } else if (udf->scriptType == TSDB_FUNC_SCRIPT_PYTHON) {
    snprintf(path, PATH_MAX, "%s" TD_DIRSEP "%s_%d_%" PRIx64 ".py", global.udfDataDir, udf->name, udf->version,
             udf->createdTime);
  } else {
#ifdef WINDOWS
    snprintf(path, PATH_MAX, "%s" TD_DIRSEP "%s_%d_%" PRIx64, global.udfDataDir, udf->name, udf->version,
             udf->createdTime);
#else
    snprintf(path, PATH_MAX, "%s" TD_DIRSEP "lib%s_%d_%" PRIx64, global.udfDataDir, udf->name, udf->version,
             udf->createdTime);
#endif
  }
}

int32_t udfdSaveFuncBodyToFile(SFuncInfo *pFuncInfo, SUdf *udf) {
  TAOS_UDF_CHECK_PTR_RCODE(pFuncInfo, udf);
  if (!osDataSpaceAvailable()) {
    terrno = TSDB_CODE_NO_DISKSPACE;
    fnError("udfd create shared library failed since %s", terrstr());
    return terrno;
  }

  int32_t code = taosEnsurePrivateDir(global.udfDataDir);
  if (code != TSDB_CODE_SUCCESS) {
    fnError("udfd udf source directory %s is not private since %s", global.udfDataDir, tstrerror(code));
    return code;
  }

  char path[PATH_MAX] = {0};
  udfdGetFuncBodyPath(udf, path);
  TdFilePtr existing = taosOpenPrivateFile(path, TD_FILE_READ);
  if (existing != NULL) {
    (void)taosCloseFile(&existing);
    tstrncpy(udf->path, path, PATH_MAX);
    fnInfo("udfd func body file. reuse existing file %s", path);
    return TSDB_CODE_SUCCESS;
  }

  char tmpPath[PATH_MAX] = {0};
  taosGetTmpfilePath(global.udfDataDir, "udf-body", tmpPath);
  TdFilePtr file = taosOpenPrivateFile(tmpPath, TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (file == NULL) {
    fnError("udfd write udf shared library: %s failed since %s", tmpPath, terrstr());
    return TSDB_CODE_FILE_CORRUPTED;
  }
  int64_t count = taosWriteFile(file, pFuncInfo->pCode, pFuncInfo->codeSize);
  int32_t closeCode = taosCloseFile(&file);
  if (count != pFuncInfo->codeSize || closeCode != 0) {
    fnError("udfd write udf shared library %s failed", tmpPath);
    (void)taosRemoveFile(tmpPath);
    return TSDB_CODE_FILE_CORRUPTED;
  }
  if (taosRenameFile(tmpPath, path) != 0) {
    fnError("udfd rename udf shared library %s to %s failed since %s", tmpPath, path, terrstr());
    (void)taosRemoveFile(tmpPath);
    return TSDB_CODE_FILE_CORRUPTED;
  }

  tstrncpy(udf->path, path, PATH_MAX);
  return TSDB_CODE_SUCCESS;
}

void udfdProcessRpcRsp(void *parent, SRpcMsg *pMsg, SEpSet *pEpSet) {
  TAOS_UDF_CHECK_PTR_RVOID(parent, pMsg);
  SUdfdRpcSendRecvInfo *msgInfo = (SUdfdRpcSendRecvInfo *)pMsg->info.ahandle;

  if (pEpSet) {
    if (!isEpsetEqual(&global.mgmtEp.epSet, pEpSet)) {
      updateEpSet_s(&global.mgmtEp, pEpSet);
    }
  }

  if (pMsg->code != TSDB_CODE_SUCCESS) {
    fnError("udfd rpc error, code:%s", tstrerror(pMsg->code));
    msgInfo->code = pMsg->code;
    goto _return;
  }

  if (msgInfo->rpcType == UDFD_RPC_MNODE_CONNECT) {
    SConnectRsp connectRsp = {0};
    if(tDeserializeSConnectRsp(pMsg->pCont, pMsg->contLen, &connectRsp) < 0){
      fnError("udfd deserialize connect response failed");
      goto _return;
    }

    int32_t now = taosGetTimestampSec();
    int32_t delta = abs(now - connectRsp.svrTimestamp);
    if (delta > 900) {
      msgInfo->code = TSDB_CODE_TIME_UNSYNCED;
      goto _return;
    }

    if (connectRsp.epSet.numOfEps == 0) {
      msgInfo->code = TSDB_CODE_APP_ERROR;
      goto _return;
    }

    if (connectRsp.dnodeNum > 1 && !isEpsetEqual(&global.mgmtEp.epSet, &connectRsp.epSet)) {
      updateEpSet_s(&global.mgmtEp, &connectRsp.epSet);
    }
    msgInfo->code = 0;
  } else if (msgInfo->rpcType == UDFD_RPC_RETRIVE_FUNC) {
    SRetrieveFuncRsp retrieveRsp = {0};
    if(tDeserializeSRetrieveFuncRsp(pMsg->pCont, pMsg->contLen, &retrieveRsp) < 0){
      fnError("udfd deserialize retrieve func response failed");
      goto _return;
    }

    SFuncInfo *pFuncInfo = (SFuncInfo *)taosArrayGet(retrieveRsp.pFuncInfos, 0);
    SUdf      *udf = msgInfo->param;
    udf->funcType = pFuncInfo->funcType;
    udf->scriptType = pFuncInfo->scriptType;
    udf->outputType = pFuncInfo->outputType;
    udf->outputLen = pFuncInfo->outputLen;
    udf->bufSize = pFuncInfo->bufSize;

    SFuncExtraInfo *pFuncExtraInfo = (SFuncExtraInfo *)taosArrayGet(retrieveRsp.pFuncExtraInfos, 0);
    udf->version = pFuncExtraInfo->funcVersion;
    udf->createdTime = pFuncExtraInfo->funcCreatedTime;
    msgInfo->code = udfdSaveFuncBodyToFile(pFuncInfo, udf);
    if (msgInfo->code != 0) {
      udf->lastFetchTime = 0;
    }
    tFreeSFuncInfo(pFuncInfo);
    taosArrayDestroy(retrieveRsp.pFuncInfos);
    taosArrayDestroy(retrieveRsp.pFuncExtraInfos);
  }

_return:
  rpcFreeCont(pMsg->pCont);
  uv_sem_post(&msgInfo->resultSem);
  return;
}

int32_t udfdFillUdfInfoFromMNode(void *clientRpc, char *udfName, SUdf *udf) {
  TAOS_UDF_CHECK_PTR_RCODE(clientRpc, udfName, udf);
  SRetrieveFuncReq retrieveReq = {0};
  retrieveReq.numOfFuncs = 1;
  retrieveReq.pFuncNames = taosArrayInit(1, TSDB_FUNC_NAME_LEN);
  if(taosArrayPush(retrieveReq.pFuncNames, udfName) == NULL) {
    taosArrayDestroy(retrieveReq.pFuncNames);
    return terrno;
  }

  int32_t contLen = tSerializeSRetrieveFuncReq(NULL, 0, &retrieveReq);
  if(contLen < 0) {
    taosArrayDestroy(retrieveReq.pFuncNames);
    return terrno;
  }
  void   *pReq = rpcMallocCont(contLen);
  if(tSerializeSRetrieveFuncReq(pReq, contLen, &retrieveReq)  < 0) {
    taosArrayDestroy(retrieveReq.pFuncNames);
    rpcFreeCont(pReq);
    return terrno;
  }
  taosArrayDestroy(retrieveReq.pFuncNames);

  SUdfdRpcSendRecvInfo *msgInfo = taosMemoryCalloc(1, sizeof(SUdfdRpcSendRecvInfo));
  if(NULL == msgInfo) {
    return terrno;
  }
  msgInfo->rpcType = UDFD_RPC_RETRIVE_FUNC;
  msgInfo->param = udf;
  if(uv_sem_init(&msgInfo->resultSem, 0)  != 0) {
    taosMemoryFree(msgInfo);
    return TSDB_CODE_UDF_UV_EXEC_FAILURE;
  }

  SRpcMsg rpcMsg = {0};
  rpcMsg.pCont = pReq;
  rpcMsg.contLen = contLen;
  rpcMsg.msgType = TDMT_MND_RETRIEVE_FUNC;
  rpcMsg.info.ahandle = msgInfo;
  int32_t code = rpcSendRequest(clientRpc, &global.mgmtEp.epSet, &rpcMsg, NULL);
  if (code == 0) {
    uv_sem_wait(&msgInfo->resultSem);
    uv_sem_destroy(&msgInfo->resultSem);
    code = msgInfo->code;
  }
  taosMemoryFree(msgInfo);
  return code;
}

static bool udfdRpcRfp(int32_t code, tmsg_t msgType) {
  if (code == TSDB_CODE_RPC_NETWORK_UNAVAIL || code == TSDB_CODE_RPC_BROKEN_LINK || code == TSDB_CODE_SYN_NOT_LEADER ||
      code == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED || code == TSDB_CODE_SYN_RESTORING ||
      code == TSDB_CODE_MNODE_NOT_FOUND || code == TSDB_CODE_APP_IS_STARTING || code == TSDB_CODE_APP_IS_STOPPING) {
    if (msgType == TDMT_SCH_QUERY || msgType == TDMT_SCH_MERGE_QUERY || msgType == TDMT_SCH_FETCH ||
        msgType == TDMT_SCH_MERGE_FETCH || msgType == TDMT_SCH_TASK_NOTIFY) {
      return false;
    }
    return true;
  } else {
    return false;
  }
}

int initEpSetFromCfg(const char *firstEp, const char *secondEp, SCorEpSet *pEpSet) {
  pEpSet->version = 0;

  // init mnode ip set
  SEpSet *mgmtEpSet = &(pEpSet->epSet);
  mgmtEpSet->numOfEps = 0;
  mgmtEpSet->inUse = 0;

  if (firstEp && firstEp[0] != 0) {
    if (strlen(firstEp) >= TSDB_EP_LEN) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return -1;
    }

    int32_t code = taosGetFqdnPortFromEp(firstEp, &mgmtEpSet->eps[0]);
    if (code != TSDB_CODE_SUCCESS) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return terrno;
    }

    mgmtEpSet->numOfEps++;
  }

  if (secondEp && secondEp[0] != 0) {
    if (strlen(secondEp) >= TSDB_EP_LEN) {
      terrno = TSDB_CODE_TSC_INVALID_FQDN;
      return -1;
    }

    int32_t code = taosGetFqdnPortFromEp(secondEp, &mgmtEpSet->eps[mgmtEpSet->numOfEps]);
    if (code != TSDB_CODE_SUCCESS) {
      fnError("invalid ep %s", secondEp);
    } else {
      mgmtEpSet->numOfEps++;
    }
  }

  if (mgmtEpSet->numOfEps == 0) {
    terrno = TSDB_CODE_TSC_INVALID_FQDN;
    return -1;
  }

  return 0;
}

int32_t udfdOpenClientRpc() {
  SRpcInit rpcInit = {0};
  rpcInit.label = "UDFD";
  rpcInit.numOfThreads = 1;
  rpcInit.cfp = (RpcCfp)udfdProcessRpcRsp;
  rpcInit.sessions = 1024;
  rpcInit.connType = TAOS_CONN_CLIENT;
  rpcInit.idleTime = tsShellActivityTimer * 1000;
  rpcInit.user = TSDB_DEFAULT_USER;
  rpcInit.parent = &global;
  rpcInit.rfp = udfdRpcRfp;
  rpcInit.compressSize = tsCompressMsgSize;

  int32_t connLimitNum = tsNumOfRpcSessions / (tsNumOfRpcThreads * 3);
  connLimitNum = TMAX(connLimitNum, 10);
  connLimitNum = TMIN(connLimitNum, 500);
  rpcInit.connLimitNum = connLimitNum;
  rpcInit.timeToGetConn = tsTimeToGetAvailableConn;

  rpcInit.enableSSL = tsEnableTLS;
  rpcInit.enableSasl = tsEnableSasl;
  memcpy(rpcInit.caPath, tsTLSCaPath, strlen(tsTLSCaPath));
  memcpy(rpcInit.certPath, tsTLSSvrCertPath, strlen(tsTLSSvrCertPath));
  memcpy(rpcInit.keyPath, tsTLSSvrKeyPath, strlen(tsTLSSvrKeyPath));
  memcpy(rpcInit.cliCertPath, tsTLSCliCertPath, strlen(tsTLSCliCertPath));
  memcpy(rpcInit.cliKeyPath, tsTLSCliKeyPath, strlen(tsTLSCliKeyPath));
  TAOS_CHECK_RETURN(taosVersionStrToInt(td_version, &rpcInit.compatibilityVer));

  global.clientRpc = rpcOpen(&rpcInit);
  if (global.clientRpc == NULL) {
    fnError("failed to init dnode rpc client");
    return terrno;
  }
  return 0;
}

void udfdCloseClientRpc() {
  fnInfo("udfd begin closing rpc");
  rpcClose(global.clientRpc);
  fnInfo("udfd finish closing rpc");
}

void udfdOnWrite(uv_write_t *req, int status) {
  TAOS_UDF_CHECK_PTR_RVOID(req);
  SUvUdfWork *work = (SUvUdfWork *)req->data;
  if (status < 0) {
    fnError("udfd send response error, length:%zu code:%s", work->output.len, uv_err_name(status));
  }
  // remove work from the connection work list
  if (work->conn != NULL) {
    SUvUdfWork **ppWork;
    for (ppWork = &work->conn->pWorkList; *ppWork && (*ppWork != work); ppWork = &((*ppWork)->pWorkNext)) {
    }
    if (*ppWork == work) {
      *ppWork = work->pWorkNext;
    } else {
      fnError("work not in conn any more");
    }
  }
  taosMemoryFree(work->output.base);
  taosMemoryFree(work);
  taosMemoryFree(req);
}

void udfdSendResponse(uv_work_t *work, int status) {
  TAOS_UDF_CHECK_PTR_RVOID(work);
  SUvUdfWork *udfWork = (SUvUdfWork *)(work->data);

  bool queued = false;
  if (udfWork->conn != NULL && udfWork->output.base != NULL && udfWork->output.len > 0) {
    uv_write_t *write_req = taosMemoryMalloc(sizeof(uv_write_t));
    if (write_req == NULL) {
      fnError("udfd send response error, malloc failed");
    } else {
      write_req->data = udfWork;
      int32_t code = uv_write(write_req, udfWork->conn->client, &udfWork->output, 1, udfdOnWrite);
      if (code != 0) {
        fnError("udfd send response error %s", uv_strerror(code));
        taosMemoryFree(write_req);
      } else {
        queued = true;
      }
    }
  }
  if (!queued) {
    if (udfWork->conn != NULL) {
      SUvUdfWork **ppWork = &udfWork->conn->pWorkList;
      while (*ppWork != NULL && *ppWork != udfWork) {
        ppWork = &(*ppWork)->pWorkNext;
      }
      if (*ppWork == udfWork) {
        *ppWork = udfWork->pWorkNext;
      }
      udfdUvHandleError(udfWork->conn);
    }
    taosMemoryFree(udfWork->output.base);
    taosMemoryFree(udfWork);
  }
  taosMemoryFree(work);
}

void udfdAllocBuffer(uv_handle_t *handle, size_t suggestedSize, uv_buf_t *buf) {
  TAOS_UDF_CHECK_PTR_RVOID(handle, buf);
  SUdfdUvConn *ctx = handle->data;
  int32_t      msgHeadSize = sizeof(int32_t) + sizeof(int64_t);
  if (ctx->inputCap == 0) {
    ctx->inputBuf = taosMemoryMalloc(msgHeadSize);
    if (ctx->inputBuf) {
      ctx->inputLen = 0;
      ctx->inputCap = msgHeadSize;
      ctx->inputTotal = -1;

      buf->base = ctx->inputBuf;
      buf->len = ctx->inputCap;
    } else {
      fnError("udfd cannot allocate enough memory")
      buf->base = NULL;
      buf->len = 0;
      udfdUvHandleError(ctx);
    }
  } else if (ctx->inputTotal == -1 && ctx->inputLen < msgHeadSize) {
    buf->base = ctx->inputBuf + ctx->inputLen;
    buf->len = msgHeadSize - ctx->inputLen;
  } else {
    ctx->inputCap = ctx->inputTotal > ctx->inputCap ? ctx->inputTotal : ctx->inputCap;
    void *inputBuf = taosMemoryRealloc(ctx->inputBuf, ctx->inputCap);
    if (inputBuf) {
      ctx->inputBuf = inputBuf;
      buf->base = ctx->inputBuf + ctx->inputLen;
      buf->len = ctx->inputCap - ctx->inputLen;
    } else {
      fnError("udfd cannot allocate enough memory")
      buf->base = NULL;
      buf->len = 0;
      udfdUvHandleError(ctx);
    }
  }
}

bool isUdfdUvMsgComplete(SUdfdUvConn *pipe) {
  if (pipe == NULL) {
    fnError("udfd pipe is NULL, LINE:%d", __LINE__);
    return false;
  }
  if (pipe->inputTotal == -1 && pipe->inputLen >= sizeof(int32_t)) {
    (void)memcpy(&pipe->inputTotal, pipe->inputBuf, sizeof(pipe->inputTotal));
    const int32_t minRequestBytes = sizeof(int32_t) + sizeof(int64_t) + sizeof(int8_t) + sizeof(int64_t);
    if (pipe->inputTotal < minRequestBytes ||
        pipe->inputTotal > TSDB_MAX_MSG_SIZE) {
      fnError("invalid udf request length %d", pipe->inputTotal);
      udfdUvHandleError(pipe);
      return false;
    }
  }
  if (pipe->inputLen == pipe->inputCap && pipe->inputTotal == pipe->inputCap) {
    fnDebug("receive request complete. length %d", pipe->inputLen);
    return true;
  }
  return false;
}

void udfdHandleRequest(SUdfdUvConn *conn) {
  TAOS_UDF_CHECK_PTR_RVOID(conn);
  char   *inputBuf = conn->inputBuf;
  int32_t inputLen = conn->inputLen;

  uv_work_t  *work = taosMemoryMalloc(sizeof(uv_work_t));
  if(work == NULL) {
    fnError("udfd malloc work failed");
    return;
  }
  SUvUdfWork *udfWork = taosMemoryCalloc(1, sizeof(SUvUdfWork));
  if(udfWork == NULL) {
    fnError("udfd malloc udf work failed");
    taosMemoryFree(work);
    return;
  }
  udfWork->conn = conn;
  atomic_store_64(&udfWork->connId, conn->connId);
  udfWork->pWorkNext = conn->pWorkList;
  conn->pWorkList = udfWork;
  udfWork->input = uv_buf_init(inputBuf, inputLen);
  conn->inputBuf = NULL;
  conn->inputLen = 0;
  conn->inputCap = 0;
  conn->inputTotal = -1;
  work->data = udfWork;
  if(uv_queue_work(global.loop, work, udfdProcessRequest, udfdSendResponse) != 0)
  {
    fnError("udfd queue work failed");
    conn->pWorkList = udfWork->pWorkNext;
    taosMemoryFree(udfWork->input.base);
    taosMemoryFree(work);
    taosMemoryFree(udfWork);
    udfdUvHandleError(conn);
  }
}

static void udfdReleaseConnectionHandlesWork(uv_work_t *work) {
  SUdfdUvConn *conn = work->data;
  udfdReleaseConnectionHandles(conn->handlesToRelease);
}

static void udfdFreeClosedConnection(uv_work_t *work, int status) {
  TAOS_UNUSED(status);
  SUdfdUvConn *conn = work->data;
  taosMemoryFree(conn);
}

void udfdPipeCloseCb(uv_handle_t *pipe) {
  TAOS_UDF_CHECK_PTR_RVOID(pipe);
  SUdfdUvConn *conn = pipe->data;
  SUvUdfWork  *pWork = conn->pWorkList;
  while (pWork != NULL) {
    atomic_store_64(&pWork->connId, 0);
    pWork->conn = NULL;
    pWork = pWork->pWorkNext;
  }

  if (conn->connId > 0) {
    conn->handlesToRelease = udfdDetachConnectionHandles(conn->connId);
  }

  taosMemoryFree(conn->client);
  taosMemoryFree(conn->inputBuf);
  if (conn->handlesToRelease == NULL) {
    taosMemoryFree(conn);
    return;
  }
  conn->cleanupWork.data = conn;
  int code = uv_queue_work(global.loop, &conn->cleanupWork, udfdReleaseConnectionHandlesWork, udfdFreeClosedConnection);
  if (code != 0) {
    fnError("udfd queue handle cleanup failed: %s", uv_strerror(code));
    udfdReleaseConnectionHandles(conn->handlesToRelease);
    taosMemoryFree(conn);
  }
}

void udfdPipeRead(uv_stream_t *client, ssize_t nread, const uv_buf_t *buf) {
  TAOS_UDF_CHECK_PTR_RVOID(client, buf);
  fnDebug("udfd read %zd bytes from client", nread);
  if (nread == 0) return;

  SUdfdUvConn *conn = client->data;

  if (nread > 0) {
    conn->inputLen += nread;
    if (isUdfdUvMsgComplete(conn)) {
      udfdHandleRequest(conn);
    } else {
      // log error or continue;
    }
    return;
  }

  if (nread < 0) {
    if (nread == UV_EOF) {
      fnInfo("udfd pipe read EOF");
    } else {
      fnError("Receive error %s", uv_err_name(nread));
    }
    udfdUvHandleError(conn);
  }
}

void udfdOnNewConnection(uv_stream_t *server, int status) {
  TAOS_UDF_CHECK_PTR_RVOID(server);
  if (status < 0) {
    fnError("udfd new connection error, code:%s", uv_strerror(status));
    return;
  }
  int32_t code = 0;

  uv_pipe_t *client = (uv_pipe_t *)taosMemoryMalloc(sizeof(uv_pipe_t));
  if(client == NULL) {
    fnError("udfd pipe malloc failed");
    return;
  }
  code = uv_pipe_init(global.loop, client, 0);
  if (code) {
    fnError("udfd pipe init error %s", uv_strerror(code));
    taosMemoryFree(client);
    return;
  }
  if (uv_accept(server, (uv_stream_t *)client) == 0) {
    SUdfdUvConn *ctx = taosMemoryCalloc(1, sizeof(SUdfdUvConn));
    if(ctx == NULL) {
      fnError("udfd conn malloc failed");
      goto _exit;
    }
    ctx->pWorkList = NULL;
    ctx->connId = atomic_add_fetch_64(&global.nextConnId, 1);
    ctx->client = (uv_stream_t *)client;
    ctx->inputTotal = -1;
    client->data = ctx;
    ctx->client = (uv_stream_t *)client;
    code = uv_read_start((uv_stream_t *)client, udfdAllocBuffer, udfdPipeRead);
    if (code) {
      fnError("udfd read start error %s", uv_strerror(code));
      udfdUvHandleError(ctx);
    }
    return;
  }
_exit:
    uv_close((uv_handle_t *)client, NULL);
    taosMemoryFree(client);
}

void udfdIntrSignalHandler(uv_signal_t *handle, int signum) {
  TAOS_UDF_CHECK_PTR_RVOID(handle);
  fnInfo("udfd signal received: %d\n", signum);
  uv_fs_t req;
  int32_t code = uv_fs_unlink(global.loop, &req, global.listenPipeName, NULL);
  if(code) {
    fnError("remove listening pipe %s failed, reason:%s, lino:%d", global.listenPipeName, uv_strerror(code), __LINE__);
  }
  code = uv_signal_stop(handle);
  if(code) {
    fnError("stop signal handler failed, reason:%s", uv_strerror(code));
  }
  uv_stop(global.loop);
}

static int32_t udfdParseArgs(int32_t argc, char *argv[]) {
  for (int32_t i = 1; i < argc; ++i) {
    if (strcmp(argv[i], "-c") == 0) {
      if (i < argc - 1) {
        if (strlen(argv[++i]) >= PATH_MAX) {
          (void)printf("config file path overflow");
          return -1;
        }
        tstrncpy(configDir, argv[i], PATH_MAX);
      } else {
        (void)printf("'-c' requires a parameter, default is %s\n", configDir);
        return -1;
      }
    } else if (strcmp(argv[i], "-V") == 0) {
      global.printVersion = true;
    } else {
    }
  }

  return 0;
}

static void udfdPrintVersion() {
  (void)printf("%sudf version: %s compatible_version: %s\n", CUS_PROMPT, td_version, td_compatible_version);
  (void)printf("git: %s\n", td_gitinfo);
  (void)printf("build: %s\n", td_buildinfo);
}

static int32_t udfdInitLog() {
  const char *logName = CUS_PROMPT "udfdlog";
  TAOS_CHECK_RETURN(taosInitLogOutput(&logName));
  return taosCreateLog(logName, 1, configDir, NULL, NULL, NULL, NULL, 0);
}

void udfdCtrlAllocBufCb(uv_handle_t *handle, size_t suggested_size, uv_buf_t *buf) {
  TAOS_UDF_CHECK_PTR_RVOID(buf);
  buf->base = taosMemoryMalloc(suggested_size);
  if (buf->base == NULL) {
    fnError("udfd ctrl pipe alloc buffer failed");
    return;
  }
  buf->len = suggested_size;
}

void udfdCtrlReadCb(uv_stream_t *q, ssize_t nread, const uv_buf_t *buf) {
  TAOS_UDF_CHECK_PTR_RVOID(q, buf);
  if (nread < 0) {
    fnError("udfd ctrl pipe read error. %s", uv_err_name(nread));
    taosMemoryFree(buf->base);
    uv_close((uv_handle_t *)q, NULL);
    uv_stop(global.loop);
    return;
  }
  fnError("udfd ctrl pipe read %zu bytes", nread);
  taosMemoryFree(buf->base);
}

static void removeListeningPipe() {
  uv_fs_t req;
  int     err = uv_fs_unlink(global.loop, &req, global.listenPipeName, NULL);
  uv_fs_req_cleanup(&req);
  if(err) {
    fnInfo("remove listening pipe %s : %s, lino:%d", global.listenPipeName, uv_strerror(err), __LINE__);
  }
}

static int32_t udfdUvInit() {
  TAOS_CHECK_RETURN(uv_loop_init(global.loop));

  if (tsStartUdfd) {  // udfd is started by taosd, which shall exit when taosd exit
    // ipc=0  -  see tudf.c counterpart. Control pipe is used only for
    // parent-death EOF; ipc=1 fails uv_pipe_open on Windows.
    TAOS_CHECK_RETURN(uv_pipe_init(global.loop, &global.ctrlPipe, 0));
    TAOS_CHECK_RETURN(uv_pipe_open(&global.ctrlPipe, 0));
    TAOS_CHECK_RETURN(uv_read_start((uv_stream_t *)&global.ctrlPipe, udfdCtrlAllocBufCb, udfdCtrlReadCb));
  }
  getUdfdPipeName(global.listenPipeName, sizeof(global.listenPipeName));

  removeListeningPipe();

  TAOS_CHECK_RETURN(uv_pipe_init(global.loop, &global.listeningPipe, 0));

  TAOS_CHECK_RETURN(uv_signal_init(global.loop, &global.intrSignal));
  TAOS_CHECK_RETURN(uv_signal_start(&global.intrSignal, udfdIntrSignalHandler, SIGINT));

  int r;
  fnInfo("bind to pipe %s", global.listenPipeName);
  if ((r = uv_pipe_bind(&global.listeningPipe, global.listenPipeName))) {
    fnError("Bind error %s", uv_err_name(r));
    removeListeningPipe();
    return -2;
  }
#ifndef WINDOWS
  uv_fs_t chmodReq;
  r = uv_fs_chmod(global.loop, &chmodReq, global.listenPipeName, 0600, NULL);
  uv_fs_req_cleanup(&chmodReq);
  if (r != 0) {
    fnError("chmod pipe %s error %s", global.listenPipeName, uv_err_name(r));
    removeListeningPipe();
    return -2;
  }
#endif
  if ((r = uv_listen((uv_stream_t *)&global.listeningPipe, 128, udfdOnNewConnection))) {
    fnError("Listen error %s", uv_err_name(r));
    removeListeningPipe();
    return -3;
  }
  return 0;
}

static void udfdCloseWalkCb(uv_handle_t *handle, void *arg) {
  if (!uv_is_closing(handle)) {
    uv_close(handle, NULL);
  }
}

static int32_t udfdGlobalDataInit() {
  uv_loop_t *loop = taosMemoryMalloc(sizeof(uv_loop_t));
  if (loop == NULL) {
    fnError("udfd init uv loop failed, mem overflow");
    return terrno;
  }
  global.loop = loop;

  if (uv_mutex_init(&global.scriptPluginsMutex) != 0) {
    fnError("udfd init script plugins mutex failed");
    taosMemoryFreeClear(global.loop);
    return TSDB_CODE_UDF_UV_EXEC_FAILURE;
  }

  global.udfsHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (global.udfsHash == NULL) {
    uv_mutex_destroy(&global.scriptPluginsMutex);
    taosMemoryFreeClear(global.loop);
    return terrno;
  }
  // taosHashSetFreeFp(global.udfsHash, udfdFreeUdf);

  if (uv_mutex_init(&global.udfsMutex) != 0) {
    fnError("udfd init udfs mutex failed");
    taosHashCleanup(global.udfsHash);
    global.udfsHash = NULL;
    uv_mutex_destroy(&global.scriptPluginsMutex);
    taosMemoryFreeClear(global.loop);
    return TSDB_CODE_UDF_UV_EXEC_FAILURE;
  }

  global.handlesHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (global.handlesHash == NULL) {
    uv_mutex_destroy(&global.udfsMutex);
    taosHashCleanup(global.udfsHash);
    global.udfsHash = NULL;
    uv_mutex_destroy(&global.scriptPluginsMutex);
    taosMemoryFreeClear(global.loop);
    return terrno;
  }
  if (uv_mutex_init(&global.handlesMutex) != 0) {
    fnError("udfd init handles mutex failed");
    taosHashCleanup(global.handlesHash);
    global.handlesHash = NULL;
    uv_mutex_destroy(&global.udfsMutex);
    taosHashCleanup(global.udfsHash);
    global.udfsHash = NULL;
    uv_mutex_destroy(&global.scriptPluginsMutex);
    taosMemoryFreeClear(global.loop);
    return TSDB_CODE_UDF_UV_EXEC_FAILURE;
  }
  global.connHandlesHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_NO_LOCK);
  if (global.connHandlesHash == NULL) {
    uv_mutex_destroy(&global.handlesMutex);
    taosHashCleanup(global.handlesHash);
    global.handlesHash = NULL;
    uv_mutex_destroy(&global.udfsMutex);
    taosHashCleanup(global.udfsHash);
    global.udfsHash = NULL;
    uv_mutex_destroy(&global.scriptPluginsMutex);
    taosMemoryFreeClear(global.loop);
    return terrno;
  }

  return 0;
}

static void udfdGlobalDataDeinit() {
  if (global.connHandlesHash != NULL) {
    taosHashCleanup(global.connHandlesHash);
    global.connHandlesHash = NULL;
  }
  if (global.handlesHash != NULL) {
    taosHashCleanup(global.handlesHash);
    global.handlesHash = NULL;
  }
  uv_mutex_destroy(&global.handlesMutex);
  uv_mutex_destroy(&global.udfsMutex);
  uv_mutex_destroy(&global.scriptPluginsMutex);
  taosMemoryFreeClear(global.loop);
  fnInfo("udfd global data deinit");
}

static void udfdRun() {
  fnInfo("start udfd event loop");
  int32_t code = uv_run(global.loop, UV_RUN_DEFAULT);
  if(code != 0) {
    fnError("udfd event loop still has active handles or requests.");
  }
  fnInfo("udfd event loop stopped.");

  TAOS_UNUSED(uv_loop_close(global.loop));

  uv_walk(global.loop, udfdCloseWalkCb, NULL);
  code = uv_run(global.loop, UV_RUN_DEFAULT);
  if(code != 0) {
    fnError("udfd event loop still has active handles or requests.");
  }
  TAOS_UNUSED(uv_loop_close(global.loop));
}

int32_t udfdInitResidentFuncs() {
  if (strlen(tsUdfdResFuncs) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  global.residentFuncs = taosArrayInit(2, TSDB_FUNC_NAME_LEN);
  char *pSave = tsUdfdResFuncs;
  char *token;
  while ((token = strtok_r(pSave, ",", &pSave)) != NULL) {
    char func[TSDB_FUNC_NAME_LEN + 1] = {0};
    tstrncpy(func, token, TSDB_FUNC_NAME_LEN);
    fnInfo("udfd add resident function %s", func);
    if(taosArrayPush(global.residentFuncs, func) == NULL)
    {
      taosArrayDestroy(global.residentFuncs);
      global.residentFuncs = NULL;
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

void udfdDeinitResidentFuncs() {
  if (global.udfsHash == NULL) {
    taosArrayDestroy(global.residentFuncs);
    global.residentFuncs = NULL;
    return;
  }
  // Shutdown has stopped all producers before this walk; no thread may mutate
  // udfsHash while its values are destroyed.
  SUdf **ppUdf = taosHashIterate(global.udfsHash, NULL);
  while (ppUdf != NULL) {
    udfdFreeUdf(*ppUdf);
    ppUdf = taosHashIterate(global.udfsHash, ppUdf);
  }
  taosHashCleanup(global.udfsHash);
  global.udfsHash = NULL;
  taosArrayDestroy(global.residentFuncs);
  global.residentFuncs = NULL;
  fnInfo("udfd resident functions are deinit");
}

int32_t udfdCreateUdfSourceDir() {
  snprintf(global.udfDataDir, PATH_MAX, "%s/.udf", tsDataDir);
  int32_t code = taosEnsurePrivateDir(global.udfDataDir);
  if (code != TSDB_CODE_SUCCESS) {
    fnWarn("udfd cannot use udf source directory %s since %s", global.udfDataDir, tstrerror(code));
    snprintf(global.udfDataDir, PATH_MAX, "%s/.udf", tsTempDir);
    code = taosEnsurePrivateDir(global.udfDataDir);
  }
  fnInfo("udfd create udf source directory %s. result: %s", global.udfDataDir, tstrerror(code));

  return code;
}

void udfdDestroyUdfSourceDir() {
  fnInfo("destroy udf source directory %s", global.udfDataDir);
  int32_t code = taosRemovePrivateDir(global.udfDataDir);
  if (code != TSDB_CODE_SUCCESS) {
    fnWarn("udfd failed to remove udf source directory %s since %s", global.udfDataDir, tstrerror(code));
  }
}

int main(int argc, char *argv[]) {
  int  code = 0;
  bool logInitialized = false;
  bool cfgInitialized = false;
  bool openClientRpcFinished = false;
  bool udfSourceDirInited = false;
  bool globalDataInited = false;
  taosSetSkipKeyCheckMode();

  if (!taosCheckSystemIsLittleEnd()) {
    (void)printf("failed to start since on non-little-end machines\n");
    return -1;
  }

  if (udfdParseArgs(argc, argv) != 0) {
    (void)printf("failed to start since parse args error\n");
    return -1;
  }

  if (global.printVersion) {
    udfdPrintVersion();
    return 0;
  }

  if (udfdInitLog() != 0) {
    // ignore create log failed, because this error no matter
    (void)printf("failed to init udfd log.");
  } else {
    logInitialized = true;  // log is initialized
  }

  if ((code = taosPreLoadCfg(configDir, NULL, NULL, NULL, NULL, 0)) != 0) {
    fnError("failed to start since pre load config error");
    goto _exit;
  }

  if ((code = dmGetEncryptKey()) != 0) {
    fnError("failed to start since failed to get encrypt key");
    goto _exit;
  }

  if ((code = tryLoadCfgFromDataDir(tsCfg)) != 0) {
    fnError("failed to start since try load config from data dir error");
    goto _exit;
  }

  if ((code = taosApplyCfg(configDir, NULL, NULL, NULL, NULL, 0)) != 0) {
    fnError("failed to start since apply config error");
    goto _exit;
  }
  cfgInitialized = true;  // cfg is initialized
  fnInfo("udfd start with config file %s", configDir);

  if (initEpSetFromCfg(tsFirst, tsSecond, &global.mgmtEp) != 0) {
    fnError("init ep set from cfg failed");
    code = -3;
    goto _exit;
  }
  fnInfo("udfd start with mnode ep %s", global.mgmtEp.epSet.eps[0].fqdn);
  if (udfdOpenClientRpc() != 0) {
    fnError("open rpc connection to mnode failed");
    code = -4;
    goto _exit;
  }
  fnInfo("udfd rpc client is opened");
  openClientRpcFinished = true;  // rpc is opened

  if (udfdCreateUdfSourceDir() != 0) {
    fnError("create udf source directory failed");
    code = -5;
    goto _exit;
  }
  udfSourceDirInited = true;  // udf source dir is created
  fnInfo("udfd udf source directory is created");

  if (udfdGlobalDataInit() != 0) {
    fnError("init global data failed");
    code = -6;
    goto _exit;
  }
  globalDataInited = true;  // global data is inited
  fnInfo("udfd global data is inited");

  if (udfdUvInit() != 0) {
    fnError("uv init failure");
    code = -7;
    goto _exit;
  }
  fnInfo("udfd uv is inited");

  if (udfdInitResidentFuncs() != 0) {
    fnError("init resident functions failed");
    code = -8;
    goto _exit;
  }
  fnInfo("udfd resident functions are inited");

  udfdRun();
  fnInfo("udfd exit normally");

  removeListeningPipe();

_exit:
  if (globalDataInited) {
    udfdRemoveConnectionHandles(0);
  }
  if (globalDataInited) {
    udfdDeinitResidentFuncs();
  }
  udfdDeinitScriptPlugins();
  if (globalDataInited) {
    udfdGlobalDataDeinit();
  }
  if (udfSourceDirInited) {
    udfdDestroyUdfSourceDir();
  }
  if (openClientRpcFinished) {
    udfdCloseClientRpc();
  }
  if (cfgInitialized) {
    taosCleanupCfg();
  }
  if (logInitialized) {
    taosCloseLog();
  }

  return code;
}
#endif
