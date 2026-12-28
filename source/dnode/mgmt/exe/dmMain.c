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
#include "dmInt.h"
#include "dmUtil.h"
#include "dmRewrite.h"
#include "mnode.h"
#include "osEnv.h"
#include "osFile.h"
#include "qworker.h"
#include "tconfig.h"
#include "tconv.h"
#include "tglobal.h"
#include "tmisce.h"
#include "tss.h"
#include "version.h"
#include "vnode.h"

extern int32_t vmOfflineCopyVnode(const char *source, const char *destination);
extern int32_t vmOfflineSplitVnodeList(const char *vnodeDir, int32_t sourceId, int32_t firstId, int32_t secondId);

#ifdef TD_JEMALLOC_ENABLED
#define ALLOW_FORBID_FUNC
#include "jemalloc/jemalloc.h"
#endif

#include "cus_name.h"

// clang-format off
#define DM_APOLLO_URL    "The apollo string to use when configuring the server, such as: -a 'jsonFile:./tests/cfg.json', cfg.json text can be '{\"fqdn\":\"td1\"}'."
#define DM_CFG_DIR       "Configuration directory."
#define DM_DMP_CFG       "Dump configuration."
#define DM_SDB_INFO      "Dump sdb info."
#define DM_ENV_CMD       "The env cmd variable string to use when configuring the server, such as: -e 'TAOS_FQDN=td1'."
#define DM_ENV_FILE      "The env variable file path to use when configuring the server, default is './.env', .env text can be 'TAOS_FQDN=td1'."
#define DM_MACHINE_CODE  "Get machine code."
#define DM_LOG_OUTPUT    "Specify log output. Options:\n\r\t\t\t   stdout, stderr, /dev/null, <directory>, <directory>/<filename>, <filename>\n\r\t\t\t   * If OUTPUT contains an absolute directory, logs will be stored in that directory instead of logDir.\n\r\t\t\t   * If OUTPUT contains a relative directory, logs will be stored in the directory combined with logDir and the relative directory."
#define DM_SOD_ENFORCE   "\t   Enable mandatory Separation of Duties (SoD). This parameter only applies to mnode leader. Once SYSDBA, SYSSEC, and SYSAUDIT\n\r\t\t\t   roles are assigned to separate regular users, the root account will be disabled permanently."
#define DM_VERSION       "Print program version."
#define DM_EMAIL         "<support@taosdata.com>"
#define DM_MEM_DBG       "Enable memory debug"
#define DM_SET_ENCRYPTKEY  "Set encrypt key. such as: -y 1234567890abcdef, the length should be less or equal to 16."
#define DM_REPAIR_MODE   "Start repair mode."
#define DM_RESTORE        "Restore from a backup chain."
#define DM_REWRITE_PRECHECK "Precheck offline endpoint rewriting."
#define DM_REWRITE_APPLY    "Apply offline endpoint rewriting from collected precheck files."

typedef enum {
  DM_REPAIR_TARGET_META = 0,
  DM_REPAIR_TARGET_TSDB,
  DM_REPAIR_TARGET_WAL,
} EDmRepairTargetType;

typedef struct {
  uint8_t reserved;
} SRepairWalVnodeOpt;

typedef struct {
  SHashObj *pByVnode;  // key: int32_t vnodeId, value: SRepairMetaVnodeOpt
  int32_t   numOfVnodes;
  bool      enabled;
} SRepairMetaOpt;

typedef struct {
  SHashObj *pByFileId;  // key: int32_t fileId, value: SRepairTsdbFileOpt
  int32_t   numOfFiles;
  bool      allFiles;
  SRepairTsdbFileOpt allFileOpt;
} SRepairTsdbVnodeOpt;

typedef struct {
  SHashObj *pByVnode;  // key: int32_t vnodeId, value: SRepairTsdbVnodeOpt
  int32_t   numOfVnodes;
  bool      enabled;
} SRepairTsdbOpt;

typedef struct {
  SHashObj *pByVnode;  // key: int32_t vnodeId, value: SRepairWalVnodeOpt
  int32_t   numOfVnodes;
  bool      enabled;
} SRepairWalOpt;

typedef struct {
  EDmRepairTargetType type;
  int32_t             vnodeId;
  int32_t             fileId;
  bool                fileIdIsWildcard;
  EDmRepairStrategy   strategy;
} SDmParsedRepairTarget;

typedef struct {
  SRepairWalOpt walOpt;
  SRepairMetaOpt metaOpt;
  SRepairTsdbOpt tsdbOpt;
} SRepairVnodeOpt;

typedef struct {
  bool withR;                 // -r
  bool hasRepairArgs;
  bool hasNodeType;           // --node-type
  bool hasBackupPath;         // --backup-path
  bool hasMode;               // --mode
  char nodeType[32];          // --node-type: vnode(only supported option now)|mnode|snode
  char backupPath[PATH_MAX];  // --backup-path
  char mode[32];              // --mode
                              //   force: single node recovery mode. (Recovery as mush data as possible with local info)
                              //   copy: copy from healthy node
  SRepairVnodeOpt  vnodeOpt;
  SRepairCopyOpt   copyOpt;
  // SRepairMnodeOpt mnodeOpt;
  // SRepairSnodeOpt snodeOpt;
} SDmRepairOption;

// clang-format on

static struct {
#ifdef WINDOWS
  bool winServiceMode;
#endif
  bool dumpConfig;
  bool dumpSdb;
  bool deleteTrans;
  bool modifySdb;
  char sdbJsonFile[PATH_MAX];
  bool flushMnode;
  int32_t splitVgId;
  bool generateGrant;
  bool memDbg;

#ifdef USE_SHARED_STORAGE
  bool checkSs;
#endif

  bool            printAuth;
  bool            printVersion;
  bool            printHelp;
  bool            printRepairHelp;
  char            envFile[PATH_MAX];
  char            apolloUrl[PATH_MAX];
  const char    **envCmd;
  SArray         *pArgs;  // SConfigPair
  int64_t         startTime;
  bool            generateCode;
  bool            runRepairFlow;
  bool            runCopyMode;
  char            encryptKey[ENCRYPT_KEY_LEN + 1];
  SDmRepairOption repairOpt;
  SDmRestoreOption restoreOpt;
  SDmRewriteEndpointsOption rewriteEndpointsOpt;
} global = {0};

extern int32_t cryptLoadProviders();
static int32_t dmFinalizeRepairOption(void);
static int32_t dmFinalizeRestoreOption(void);
static int32_t dmParseArgs(int32_t argc, char const *argv[]);
static void    dmSetDebugFlag(int32_t signum, void *sigInfo, void *context) { (void)taosSetGlobalDebugFlag(143); }
static void    dmSetAssert(int32_t signum, void *sigInfo, void *context) { tsAssert = 1; }

static void dmStopDnode(int signum, void *sigInfo, void *context) {
  // taosIgnSignal(SIGUSR1);
  // taosIgnSignal(SIGUSR2);
#ifndef TD_ASTRA
  if (taosIgnSignal(SIGTERM) != 0) {
    dWarn("failed to ignore signal SIGTERM");
  }
  if (taosIgnSignal(SIGHUP) != 0) {
    dWarn("failed to ignore signal SIGHUP");
  }
  if (taosIgnSignal(SIGINT) != 0) {
    dWarn("failed to ignore signal SIGINT");
  }
  if (taosIgnSignal(SIGABRT) != 0) {
    dWarn("failed to ignore signal SIGABRT");
  }
  if (taosIgnSignal(SIGBREAK) != 0) {
    dWarn("failed to ignore signal SIGBREAK");
  }
#endif
  dInfo("shut down signal is %d", signum);
#if !defined(WINDOWS) && !defined(TD_ASTRA)
  if (sigInfo != NULL) {
    dInfo("sender PID:%d cmdline:%s", ((siginfo_t *)sigInfo)->si_pid,
          taosGetCmdlineByPID(((siginfo_t *)sigInfo)->si_pid));
  }
#endif

  dmStop();
}

void dmStopDaemon() { dmStopDnode(SIGTERM, NULL, NULL); }

void dmLogCrash(int signum, void *sigInfo, void *context) {
  // taosIgnSignal(SIGTERM);
  // taosIgnSignal(SIGHUP);
  // taosIgnSignal(SIGINT);
  // taosIgnSignal(SIGBREAK);
  dInfo("crash signal is %d", signum);

#ifndef WINDOWS
  if (taosIgnSignal(SIGBUS) != 0) {
    dWarn("failed to ignore signal SIGBUS");
  }
#endif
  if (taosIgnSignal(SIGABRT) != 0) {
    dWarn("failed to ignore signal SIGABRT");
  }
  if (taosIgnSignal(SIGFPE) != 0) {
    dWarn("failed to ignore signal SIGFPE");
  }
  if (taosIgnSignal(SIGSEGV) != 0) {
    dWarn("failed to ignore signal SIGSEGV");
  }
#ifdef USE_REPORT
  writeCrashLogToFile(signum, sigInfo, CUS_PROMPT "d", dmGetClusterId(), global.startTime);
#endif
#ifdef _TD_DARWIN_64
  exit(signum);
#elif defined(WINDOWS)
  // On Windows, restore default signal handler and re-raise to trigger SEH/FlCrashDump
  // This allows the UnhandledExceptionFilter to generate a proper minidump
  signal(signum, SIG_DFL);
  raise(signum);
  // If raise() returns (shouldn't happen), fall through to exit
  exit(signum);
#endif
}

static void dmSetSignalHandle() {
  if (taosSetSignal(SIGUSR1, dmSetDebugFlag) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGUSR2, dmSetAssert) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGTERM, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGHUP, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGINT, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGBREAK, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGABRT, dmLogCrash) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGFPE, dmLogCrash) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGSEGV, dmLogCrash) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
#ifndef WINDOWS
  if (taosSetSignal(SIGTSTP, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGQUIT, dmStopDnode) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
  if (taosSetSignal(SIGBUS, dmLogCrash) != 0) {
    dWarn("failed to set signal SIGUSR1");
  }
#endif
}

static bool dmMatchLongOption(const char *arg, const char *opt, const char **pVal) {
  int32_t optLen = (int32_t)strlen(opt);
  if (strncmp(arg, opt, optLen) != 0) {
    return false;
  }

  if (arg[optLen] == '\0') {
    *pVal = NULL;
    return true;
  }

  if (arg[optLen] == '=') {
    *pVal = arg + optLen + 1;
    return true;
  }

  return false;
}

static int32_t dmParseLongOptionValue(int32_t argc, char const *argv[], int32_t *pIndex, const char *opt, char *buf,
                                      int32_t bufLen, bool *pMatched) {
  const char *val = NULL;
  *pMatched = false;
  if (!dmMatchLongOption(argv[*pIndex], opt, &val)) {
    return TSDB_CODE_SUCCESS;
  }
  *pMatched = true;

  if (val == NULL) {
    if (*pIndex >= argc - 1 || argv[*pIndex + 1][0] == '-') {
      printf("'%s' requires a parameter\n", opt);
      return TSDB_CODE_INVALID_PARA;
    }
    val = argv[++(*pIndex)];
  }

  int32_t vLen = (int32_t)strlen(val);
  if (vLen <= 0 || vLen >= bufLen) {
    printf("invalid value for '%s'\n", opt);
    return TSDB_CODE_INVALID_PARA;
  }

  tstrncpy(buf, val, bufLen);
  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRewriteEndpoint(const char *value, size_t len, SEp *pEp) {
  const char *host = value;
  const char *colon = memchr(value, ':', len);
  size_t      hostLen = colon == NULL ? 0 : (size_t)(colon - host);
  if (len > 0 && value[0] == '[') {
    const char *close = memchr(value, ']', len);
    if (close == NULL || close + 1 >= value + len || close[1] != ':') {
      return TSDB_CODE_INVALID_PARA;
    }
    host = value + 1;
    hostLen = close - host;
    colon = close + 1;
    if (memchr(host, ':', hostLen) == NULL) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  if (hostLen == 0 || hostLen >= sizeof(pEp->fqdn) ||
      colon + 1 == value + len) {
    return TSDB_CODE_INVALID_PARA;
  }
  for (size_t i = 0; i < hostLen; ++i) {
    unsigned char ch = (unsigned char)host[i];
    if (ch <= ' ' || ch == 127 || ch == '/' || ch == '\\' ||
        ch == '[' || ch == ']' || ch == '=' || ch == '@' ||
        ch == '?' || ch == '#') {
      return TSDB_CODE_INVALID_PARA;
    }
  }

  int32_t port = 0;
  for (const char *p = colon + 1; p < value + len; ++p) {
    if (*p < '0' || *p > '9') {
      return TSDB_CODE_INVALID_PARA;
    }
    port = port * 10 + (*p - '0');
    if (port > DM_REWRITE_ENDPOINTS_MAX_PORT) {
      return TSDB_CODE_INVALID_PARA;
    }
  }
  if (port == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  memcpy(pEp->fqdn, host, hostLen);
  pEp->fqdn[hostLen] = '\0';
  pEp->port = (uint16_t)port;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmAddEndpointMapping(const char *value) {
  SDmRewriteEndpointsOption *pOpt = &global.rewriteEndpointsOpt;
  SDmEndpointMapping         mapping = {0};
  const char                *equal = strchr(value, '=');
  if (equal == NULL || strchr(equal + 1, '=') != NULL ||
      dmParseRewriteEndpoint(value, equal - value, &mapping.source) != 0 ||
      dmParseRewriteEndpoint(equal + 1, strlen(equal + 1),
                             &mapping.target) != 0) {
    printf("invalid '--map': %s, expected oldFQDN:oldPort=newFQDN:newPort "
           "with ports in [1, %d]\n", value,
           DM_REWRITE_ENDPOINTS_MAX_PORT);
    return TSDB_CODE_INVALID_PARA;
  }

  if (pOpt->pMappings == NULL) {
    pOpt->pMappings = taosArrayInit(1, sizeof(SDmEndpointMapping));
    if (pOpt->pMappings == NULL) {
      printf("failed to allocate endpoint mappings: %s\n", tstrerror(terrno));
      return terrno;
    }
  }
  for (size_t i = 0; i < taosArrayGetSize(pOpt->pMappings); ++i) {
    const SDmEndpointMapping *pMap = taosArrayGet(pOpt->pMappings, i);
    if ((pMap->source.port == mapping.source.port &&
         strcmp(pMap->source.fqdn, mapping.source.fqdn) == 0) ||
        (pMap->target.port == mapping.target.port &&
         strcmp(pMap->target.fqdn, mapping.target.fqdn) == 0)) {
      printf("duplicate source or target endpoint in '--map': %s\n", value);
      return TSDB_CODE_INVALID_PARA;
    }
  }
  if (taosArrayPush(pOpt->pMappings, &mapping) == NULL) {
    printf("failed to append endpoint mapping: %s\n", tstrerror(terrno));
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRewriteEndpointsOption(int32_t argc,
                                            char const *argv[],
                                            int32_t *pIndex, bool *pParsed) {
  const char *options[] = {
      "--rewrite-endpoints-precheck", "--rewrite-endpoints-apply", "--map"};
  SDmRewriteEndpointsOption *pOpt = &global.rewriteEndpointsOpt;
  *pParsed = false;
  for (size_t i = 0; i < tListLen(options); ++i) {
    char value[PATH_MAX] = {0};
    int32_t code = dmParseLongOptionValue(
        argc, argv, pIndex, options[i], value, sizeof(value), pParsed);
    if (code != 0) {
      return code;
    }
    if (!*pParsed) {
      continue;
    }
    if (i == 2) {
      return dmAddEndpointMapping(value);
    }
    if (pOpt->mode != DM_REWRITE_ENDPOINTS_NONE) {
      printf("specify exactly one of '--rewrite-endpoints-precheck' and "
             "'--rewrite-endpoints-apply', only once\n");
      return TSDB_CODE_INVALID_PARA;
    }
    pOpt->mode = i == 0 ? DM_REWRITE_ENDPOINTS_PRECHECK
                       : DM_REWRITE_ENDPOINTS_APPLY;
    tstrncpy(pOpt->precheckDir, value, sizeof(pOpt->precheckDir));
    return TSDB_CODE_SUCCESS;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t dmFinalizeRewriteEndpointsOption(bool hasOtherOptions) {
  const SDmRewriteEndpointsOption *pOpt = &global.rewriteEndpointsOpt;
  size_t numOfMappings = taosArrayGetSize(pOpt->pMappings);
  if (pOpt->mode == DM_REWRITE_ENDPOINTS_NONE) {
    if (numOfMappings > 0) {
      printf("'--map' must be used with '--rewrite-endpoints-precheck'\n");
      return TSDB_CODE_INVALID_PARA;
    }
    return TSDB_CODE_SUCCESS;
  }
  if (hasOtherOptions) {
    printf("endpoint rewrite commands only accept '-c', '--map' "
           "(precheck only), and help options\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (pOpt->mode == DM_REWRITE_ENDPOINTS_APPLY && numOfMappings > 0) {
    printf("'--map' cannot be used with '--rewrite-endpoints-apply'\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (pOpt->mode == DM_REWRITE_ENDPOINTS_PRECHECK &&
      numOfMappings == 0 && !global.printHelp) {
    printf("'--rewrite-endpoints-precheck' requires at least one '--map'\n");
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRestoreIdOption(int32_t argc, char const *argv[], int32_t *pIndex, const char *opt,
                                      int64_t *pValue, bool *pMatched) {
  char    value[32] = {0};
  int32_t code = dmParseLongOptionValue(argc, argv, pIndex, opt, value, sizeof(value), pMatched);
  if (code != 0 || !*pMatched) {
    return code;
  }

  char   *end = NULL;
  int64_t parsed = taosStr2Int64(value, &end, 10);
  if (end == NULL || *end != '\0' || parsed <= 0) {
    printf("invalid value for '%s': %s\n", opt, value);
    return TSDB_CODE_INVALID_PARA;
  }

  *pValue = parsed;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRestoreOption(int32_t argc, char const *argv[], int32_t *pIndex, bool *pParsed) {
  SDmRestoreOption *pOpt = &global.restoreOpt;
  int32_t           index = *pIndex;
  bool              matched = false;

  *pParsed = false;
  if (strcmp(argv[index], "--restore") == 0 || strncmp(argv[index], "--restore=", strlen("--restore=")) == 0) {
    if (pOpt->enabled) {
      printf("--restore specified more than once\n");
      return TSDB_CODE_INVALID_PARA;
    }
    int32_t code = dmParseLongOptionValue(argc, argv, &index, "--restore", pOpt->backupChainPath,
                                           sizeof(pOpt->backupChainPath), &matched);
    if (code != 0) {
      return code;
    }
    pOpt->enabled = matched;
    matched = true;
  }

  if (!matched) {
    char    verify[2] = {0};
    bool    optMatched = false;
    int32_t code = dmParseLongOptionValue(argc, argv, &index, "--verify", verify, sizeof(verify), &optMatched);
    if (code != 0) {
      return code;
    }
    if (optMatched) {
      if (pOpt->hasVerify) {
        printf("--verify specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      if (verify[0] < '0' || verify[0] > '2' || verify[1] != '\0') {
        printf("invalid value for '--verify': %s, expected 0, 1, or 2\n", verify);
        return TSDB_CODE_INVALID_PARA;
      }
      pOpt->verify = verify[0] - '0';
      pOpt->hasVerify = true;
      matched = true;
    }
  }

  if (!matched) {
    const char *value = NULL;
    if (dmMatchLongOption(argv[index], "--verbose", &value)) {
      if (value != NULL) {
        printf("--verbose does not accept a value\n");
        return TSDB_CODE_INVALID_PARA;
      }
      if (pOpt->verbose) {
        printf("--verbose specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      pOpt->verbose = true;
      matched = true;
    }
  }

  if (!matched) {
    int64_t lastBackupId = 0;
    bool    optMatched = false;
    int32_t code = dmParseRestoreIdOption(argc, argv, &index, "--last-backup", &lastBackupId, &optMatched);
    if (code != 0) {
      return code;
    }
    if (optMatched) {
      if (pOpt->lastBackupId != 0) {
        printf("--last-backup specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      pOpt->lastBackupId = lastBackupId;
      matched = true;
    }
  }

  if (!matched) {
    char    dbName[TSDB_DB_NAME_LEN] = {0};
    bool    optMatched = false;
    int32_t code = dmParseLongOptionValue(argc, argv, &index, "--database", dbName, sizeof(dbName), &optMatched);
    if (code != 0) {
      return code;
    }
    if (optMatched) {
      if (pOpt->dbName[0] != '\0') {
        printf("--database specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      tstrncpy(pOpt->dbName, dbName, sizeof(pOpt->dbName));
      matched = true;
    }
  }

  if (!matched) {
    int64_t parallel = 0;
    bool    optMatched = false;
    int32_t code = dmParseRestoreIdOption(argc, argv, &index, "--parallel", &parallel, &optMatched);
    if (code != 0) {
      return code;
    }
    if (optMatched) {
      if (pOpt->parallel != 0) {
        printf("--parallel specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      pOpt->parallel = (int32_t)parallel;
      matched = true;
    }
  }

  if (!matched) {
    char    password[TSDB_PASSWORD_MAX_LEN + 1] = {0};
    bool    optMatched = false;
    int32_t code = dmParseLongOptionValue(argc, argv, &index, "--password", password, sizeof(password), &optMatched);
    if (code != 0) {
      return code;
    }
    if (optMatched) {
      if (pOpt->hasPassword) {
        printf("--password specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      taosEncryptPass_c((uint8_t *)password, strlen(password), pOpt->password);
      pOpt->password[sizeof(pOpt->password) - 1] = '\0';
      pOpt->hasPassword = true;
      matched = true;
    }
  }

  if (matched) {
    *pParsed = true;
    *pIndex = index;
  }
  return TSDB_CODE_SUCCESS;
}

static const char *dmRepairFileTypeName(EDmRepairTargetType fileType) {
  switch (fileType) {
    case DM_REPAIR_TARGET_META:
      return "meta";
    case DM_REPAIR_TARGET_TSDB:
      return "tsdb";
    case DM_REPAIR_TARGET_WAL:
      return "wal";
    default:
      return "unknown";
  }
}

static int32_t dmRepairTargetError(const char *raw, const char *reason) {
  printf("invalid '--repair-target %s': %s\n", raw, reason);
  return TSDB_CODE_INVALID_PARA;
}

static void dmCleanupMetaRepairOpt(SRepairMetaOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    taosHashCleanup(pOpt->pByVnode);
    pOpt->pByVnode = NULL;
  }
  pOpt->numOfVnodes = 0;
  pOpt->enabled = false;
}

static void dmCleanupWalRepairOpt(SRepairWalOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    taosHashCleanup(pOpt->pByVnode);
    pOpt->pByVnode = NULL;
  }
  pOpt->numOfVnodes = 0;
  pOpt->enabled = false;
}

static void dmCleanupTsdbRepairOpt(SRepairTsdbOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    SRepairTsdbVnodeOpt *pVnodeOpt = taosHashIterate(pOpt->pByVnode, NULL);
    while (pVnodeOpt != NULL) {
      if (pVnodeOpt->pByFileId != NULL) {
        taosHashCleanup(pVnodeOpt->pByFileId);
        pVnodeOpt->pByFileId = NULL;
      }
      pVnodeOpt = taosHashIterate(pOpt->pByVnode, pVnodeOpt);
    }

    taosHashCleanup(pOpt->pByVnode);
    pOpt->pByVnode = NULL;
  }

  pOpt->numOfVnodes = 0;
  pOpt->enabled = false;
}

static void dmCleanupRepairOption(SDmRepairOption *pOpt) {
  dmCleanupMetaRepairOpt(&pOpt->vnodeOpt.metaOpt);
  dmCleanupTsdbRepairOpt(&pOpt->vnodeOpt.tsdbOpt);
  dmCleanupWalRepairOpt(&pOpt->vnodeOpt.walOpt);
}

static bool dmParseRepairFileType(const char *token, EDmRepairTargetType *pFileType) {
  if (strcmp(token, "meta") == 0) {
    *pFileType = DM_REPAIR_TARGET_META;
    return true;
  }
  if (strcmp(token, "tsdb") == 0) {
    *pFileType = DM_REPAIR_TARGET_TSDB;
    return true;
  }
  if (strcmp(token, "wal") == 0) {
    *pFileType = DM_REPAIR_TARGET_WAL;
    return true;
  }

  return false;
}

static bool dmParseRepairStrategy(EDmRepairTargetType fileType, const char *value, EDmRepairStrategy *pStrategy) {
  if (fileType == DM_REPAIR_TARGET_META) {
    if (strcmp(value, "from_uid") == 0) {
      *pStrategy = DM_REPAIR_STRATEGY_META_FROM_UID;
      return true;
    }
    if (strcmp(value, "from_redo") == 0) {
      *pStrategy = DM_REPAIR_STRATEGY_META_FROM_REDO;
      return true;
    }
    return false;
  }

  if (fileType == DM_REPAIR_TARGET_TSDB) {
    if (strcmp(value, "drop_invalid_only") == 0) {
      *pStrategy = DM_REPAIR_STRATEGY_TSDB_DROP_INVALID_ONLY;
      return true;
    }
    if (strcmp(value, "head_only_rebuild") == 0) {
      *pStrategy = DM_REPAIR_STRATEGY_TSDB_HEAD_ONLY_REBUILD;
      return true;
    }
    if (strcmp(value, "full_rebuild") == 0) {
      *pStrategy = DM_REPAIR_STRATEGY_TSDB_FULL_REBUILD;
      return true;
    }
    return false;
  }

  return false;
}

static EDmRepairStrategy dmDefaultRepairStrategy(EDmRepairTargetType fileType) {
  switch (fileType) {
    case DM_REPAIR_TARGET_META:
      return DM_REPAIR_STRATEGY_META_FROM_UID;
    case DM_REPAIR_TARGET_TSDB:
      return DM_REPAIR_STRATEGY_TSDB_DROP_INVALID_ONLY;
    default:
      return DM_REPAIR_STRATEGY_NONE;
  }
}

static int32_t dmParseRepairPositiveInt(const char *rawTarget, const char *key, const char *value, int32_t *pOut) {
  char   *end = NULL;
  int32_t parsed = taosStr2Int32(value, &end, 10);
  if (value[0] == '\0' || end == NULL || *end != '\0' || parsed <= 0) {
    char reason[128] = {0};
    snprintf(reason, sizeof(reason), "invalid value '%s' for key '%s'", value, key);
    return dmRepairTargetError(rawTarget, reason);
  }

  *pOut = parsed;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmEnsureMetaRepairHash(SRepairMetaOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  pOpt->pByVnode = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  return pOpt->pByVnode == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t dmEnsureWalRepairHash(SRepairWalOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  pOpt->pByVnode = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  return pOpt->pByVnode == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t dmEnsureTsdbRepairHash(SRepairTsdbOpt *pOpt) {
  if (pOpt->pByVnode != NULL) {
    return TSDB_CODE_SUCCESS;
  }

  pOpt->pByVnode = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
  return pOpt->pByVnode == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t dmInsertMetaRepairTarget(SDmRepairOption *pOpt, int32_t vnodeId, EDmRepairStrategy strategy) {
  int32_t code = dmEnsureMetaRepairHash(&pOpt->vnodeOpt.metaOpt);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (taosHashGet(pOpt->vnodeOpt.metaOpt.pByVnode, &vnodeId, sizeof(vnodeId)) != NULL) {
    printf("duplicated repair target for meta vnode %d\n", vnodeId);
    return TSDB_CODE_INVALID_PARA;
  }

  SRepairMetaVnodeOpt vnodeOpt = {.strategy = strategy};
  code = taosHashPut(pOpt->vnodeOpt.metaOpt.pByVnode, &vnodeId, sizeof(vnodeId), &vnodeOpt, sizeof(vnodeOpt));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pOpt->vnodeOpt.metaOpt.enabled = true;
  pOpt->vnodeOpt.metaOpt.numOfVnodes++;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmInsertWalRepairTarget(SDmRepairOption *pOpt, int32_t vnodeId) {
  int32_t code = dmEnsureWalRepairHash(&pOpt->vnodeOpt.walOpt);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (taosHashGet(pOpt->vnodeOpt.walOpt.pByVnode, &vnodeId, sizeof(vnodeId)) != NULL) {
    printf("duplicated repair target for wal vnode %d\n", vnodeId);
    return TSDB_CODE_INVALID_PARA;
  }

  SRepairWalVnodeOpt vnodeOpt = {.reserved = 0};
  code = taosHashPut(pOpt->vnodeOpt.walOpt.pByVnode, &vnodeId, sizeof(vnodeId), &vnodeOpt, sizeof(vnodeOpt));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pOpt->vnodeOpt.walOpt.enabled = true;
  pOpt->vnodeOpt.walOpt.numOfVnodes++;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmInsertTsdbRepairTarget(SDmRepairOption *pOpt, int32_t vnodeId, int32_t fileId,
                                        bool fileIdIsWildcard, EDmRepairStrategy strategy) {
  int32_t code = dmEnsureTsdbRepairHash(&pOpt->vnodeOpt.tsdbOpt);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SRepairTsdbVnodeOpt *pVnodeOpt = taosHashGet(pOpt->vnodeOpt.tsdbOpt.pByVnode, &vnodeId, sizeof(vnodeId));
  if (pVnodeOpt == NULL) {
    SRepairTsdbVnodeOpt vnodeOpt = {0};
    vnodeOpt.pByFileId = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_NO_LOCK);
    if (vnodeOpt.pByFileId == NULL) {
      return terrno;
    }

    code = taosHashPut(pOpt->vnodeOpt.tsdbOpt.pByVnode, &vnodeId, sizeof(vnodeId), &vnodeOpt, sizeof(vnodeOpt));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(vnodeOpt.pByFileId);
      return code;
    }

    pOpt->vnodeOpt.tsdbOpt.numOfVnodes++;
    pVnodeOpt = taosHashGet(pOpt->vnodeOpt.tsdbOpt.pByVnode, &vnodeId, sizeof(vnodeId));
    if (pVnodeOpt == NULL) {
      return TSDB_CODE_FAILED;
    }
  }

  if (fileIdIsWildcard) {
    if (pVnodeOpt->allFiles || pVnodeOpt->numOfFiles > 0) {
      printf("fileid=* overlaps existing tsdb repair targets for vnode %d\n", vnodeId);
      return TSDB_CODE_INVALID_PARA;
    }

    pVnodeOpt->allFiles = true;
    pVnodeOpt->allFileOpt.strategy = strategy;
    pOpt->vnodeOpt.tsdbOpt.enabled = true;
    return TSDB_CODE_SUCCESS;
  }

  if (pVnodeOpt->allFiles) {
    printf("fileid=* overlaps existing tsdb repair targets for vnode %d\n", vnodeId);
    return TSDB_CODE_INVALID_PARA;
  }

  if (taosHashGet(pVnodeOpt->pByFileId, &fileId, sizeof(fileId)) != NULL) {
    printf("duplicated repair target for tsdb vnode %d fileid %d\n", vnodeId, fileId);
    return TSDB_CODE_INVALID_PARA;
  }

  SRepairTsdbFileOpt fileOpt = {.strategy = strategy};
  code = taosHashPut(pVnodeOpt->pByFileId, &fileId, sizeof(fileId), &fileOpt, sizeof(fileOpt));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pVnodeOpt->numOfFiles++;
  pOpt->vnodeOpt.tsdbOpt.enabled = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRepairTarget(const char *raw, SDmParsedRepairTarget *pTarget) {
  char buf[PATH_MAX] = {0};
  tstrncpy(buf, raw, sizeof(buf));

  memset(pTarget, 0, sizeof(*pTarget));

  bool  hasFileType = false;
  bool  hasVnode = false;
  bool  hasFileId = false;
  bool  hasStrategy = false;
  char *cursor = buf;

  while (cursor != NULL) {
    char *next = strchr(cursor, ':');
    if (next != NULL) {
      *next = '\0';
    }

    if (cursor[0] == '\0') {
      return dmRepairTargetError(raw, "empty segment is not allowed");
    }

    if (!hasFileType) {
      if (!dmParseRepairFileType(cursor, &pTarget->type)) {
        char reason[128] = {0};
        snprintf(reason, sizeof(reason), "unknown file type '%s'", cursor);
        return dmRepairTargetError(raw, reason);
      }
      hasFileType = true;
    } else {
      char *eq = strchr(cursor, '=');
      if (eq == NULL || eq == cursor || eq[1] == '\0') {
        return dmRepairTargetError(raw, "expected key=value after ':'");
      }

      *eq = '\0';
      const char *key = cursor;
      const char *value = eq + 1;

      if (strcmp(key, "vnode") == 0) {
        if (hasVnode) {
          return dmRepairTargetError(raw, "duplicated key 'vnode'");
        }
        int32_t code = dmParseRepairPositiveInt(raw, key, value, &pTarget->vnodeId);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        hasVnode = true;
      } else if (strcmp(key, "fileid") == 0) {
        if (pTarget->type != DM_REPAIR_TARGET_TSDB) {
          char reason[128] = {0};
          snprintf(reason, sizeof(reason), "key 'fileid' is not allowed for file type '%s'",
                   dmRepairFileTypeName(pTarget->type));
          return dmRepairTargetError(raw, reason);
        }
        if (hasFileId) {
          return dmRepairTargetError(raw, "duplicated key 'fileid'");
        }
        if (strcmp(value, "*") == 0) {
          pTarget->fileId = 0;
          pTarget->fileIdIsWildcard = true;
        } else {
          int32_t code = dmParseRepairPositiveInt(raw, key, value, &pTarget->fileId);
          if (code != TSDB_CODE_SUCCESS) {
            return code;
          }
        }
        hasFileId = true;
      } else if (strcmp(key, "strategy") == 0) {
        if (pTarget->type == DM_REPAIR_TARGET_WAL) {
          return dmRepairTargetError(raw, "key 'strategy' is not supported for file type 'wal' in current phase");
        }
        if (hasStrategy) {
          return dmRepairTargetError(raw, "duplicated key 'strategy'");
        }
        if (!dmParseRepairStrategy(pTarget->type, value, &pTarget->strategy)) {
          char reason[160] = {0};
          snprintf(reason, sizeof(reason), "invalid strategy '%s' for file type '%s'", value,
                   dmRepairFileTypeName(pTarget->type));
          return dmRepairTargetError(raw, reason);
        }
        hasStrategy = true;
      } else {
        char reason[128] = {0};
        snprintf(reason, sizeof(reason), "unknown key '%s'", key);
        return dmRepairTargetError(raw, reason);
      }
    }

    if (next == NULL) {
      break;
    }
    cursor = next + 1;
  }

  if (!hasVnode) {
    return dmRepairTargetError(raw, "missing required key 'vnode'");
  }

  if (pTarget->type == DM_REPAIR_TARGET_TSDB && !hasFileId) {
    return dmRepairTargetError(raw, "missing required key 'fileid'");
  }

  if (!hasStrategy) {
    pTarget->strategy = dmDefaultRepairStrategy(pTarget->type);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t dmValidateRepairOption() {
  SDmRepairOption *pOpt = &global.repairOpt;

  if (!pOpt->hasMode) {
    printf("missing '--mode' in repair mode\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (strcmp(pOpt->mode, "force") != 0) {
    printf("'--repair-target' requires '--mode force'\n");
    return TSDB_CODE_INVALID_PARA;
  }

  if (!pOpt->hasNodeType) {
    printf("missing '--node-type' in repair mode\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (strcmp(pOpt->nodeType, "vnode") != 0) {
    printf("'--repair-target' currently only supports '--node-type vnode'\n");
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  if (!pOpt->vnodeOpt.metaOpt.enabled && !pOpt->vnodeOpt.tsdbOpt.enabled && !pOpt->vnodeOpt.walOpt.enabled) {
    printf("missing '--repair-target' in repair mode\n");
    return TSDB_CODE_INVALID_PARA;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t dmParseRepairOption(int32_t argc, char const *argv[], int32_t *pIndex, bool *pParsed) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          index = *pIndex;
  bool             matched = false;
  bool             optMatched = false;
  SDmRepairOption *pOpt = &global.repairOpt;

  *pParsed = false;

  code = dmParseLongOptionValue(argc, argv, &index, "--node-type", pOpt->nodeType, sizeof(pOpt->nodeType), &optMatched);
  if (code != 0) return code;
  if (optMatched) {
    pOpt->hasRepairArgs = true;
    pOpt->hasNodeType = true;
    matched = true;
  }

  if (!matched) {
    code = dmParseLongOptionValue(argc, argv, &index, "--backup-path", pOpt->backupPath, sizeof(pOpt->backupPath),
                                  &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      pOpt->hasRepairArgs = true;
      pOpt->hasBackupPath = true;
      matched = true;
    }
  }

  if (!matched) {
    code = dmParseLongOptionValue(argc, argv, &index, "--mode", pOpt->mode, sizeof(pOpt->mode), &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      pOpt->hasRepairArgs = true;
      pOpt->hasMode = true;
      matched = true;
    }
  }

  if (!matched) {
    char targetBuf[PATH_MAX] = {0};
    code = dmParseLongOptionValue(argc, argv, &index, "--repair-target", targetBuf, sizeof(targetBuf), &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      SDmParsedRepairTarget target = {0};
      code = dmParseRepairTarget(targetBuf, &target);
      if (code != 0) return code;
      switch (target.type) {
        case DM_REPAIR_TARGET_META:
          code = dmInsertMetaRepairTarget(pOpt, target.vnodeId, target.strategy);
          break;
        case DM_REPAIR_TARGET_TSDB:
          code = dmInsertTsdbRepairTarget(pOpt, target.vnodeId, target.fileId, target.fileIdIsWildcard,
                                          target.strategy);
          break;
        case DM_REPAIR_TARGET_WAL:
          code = dmInsertWalRepairTarget(pOpt, target.vnodeId);
          break;
        default:
          code = TSDB_CODE_INVALID_PARA;
          break;
      }
      if (code != TSDB_CODE_SUCCESS) return code;
      pOpt->hasRepairArgs = true;
      matched = true;
    }
  }

  if (!matched) {
    char sourceCfgBuf[PATH_MAX] = {0};
    code = dmParseLongOptionValue(argc, argv, &index, "--source-cfg", sourceCfgBuf, sizeof(sourceCfgBuf), &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      tstrncpy(global.repairOpt.copyOpt.sourceCfg, sourceCfgBuf, PATH_MAX);
      pOpt->hasRepairArgs = true;
      matched = true;
    }
  }

  if (!matched) {
    char sourceHostBuf[256] = {0};
    code = dmParseLongOptionValue(argc, argv, &index, "--source-host", sourceHostBuf, sizeof(sourceHostBuf), &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      tstrncpy(global.repairOpt.copyOpt.sourceHost, sourceHostBuf, sizeof(global.repairOpt.copyOpt.sourceHost));
      pOpt->hasRepairArgs = true;
      matched = true;
    }
  }

  if (!matched) {
    char vnodeBuf[PATH_MAX] = {0};
    code = dmParseLongOptionValue(argc, argv, &index, "--vnode", vnodeBuf, sizeof(vnodeBuf), &optMatched);
    if (code != 0) return code;
    if (optMatched) {
      if (global.repairOpt.copyOpt.vnodeIds != NULL) {
        printf("--vnode specified more than once\n");
        return TSDB_CODE_INVALID_PARA;
      }
      global.repairOpt.copyOpt.vnodeIds = dmParseVnodeIds(vnodeBuf);
      if (global.repairOpt.copyOpt.vnodeIds == NULL) {
        printf("invalid --vnode format: '%s'\n", vnodeBuf);
        return TSDB_CODE_INVALID_PARA;
      }
      pOpt->hasRepairArgs = true;
      matched = true;
    }
  }

  if (matched) {
    *pParsed = true;
    *pIndex = index;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t dmFinalizeRepairOption() {
  SDmRepairOption *pOpt = &global.repairOpt;
  global.runRepairFlow = false;
  global.runCopyMode = false;

  if ((pOpt->vnodeOpt.metaOpt.enabled || pOpt->vnodeOpt.tsdbOpt.enabled || pOpt->vnodeOpt.walOpt.enabled) &&
      !pOpt->withR) {
    printf("'--repair-target' must be used with '-r'\n");
    return TSDB_CODE_INVALID_PARA;
  }

  if (pOpt->hasRepairArgs && !pOpt->withR) {
    printf("repair options must be used with '-r'\n");
    return TSDB_CODE_INVALID_PARA;
  }

  if (global.printHelp && pOpt->withR) {
    global.printRepairHelp = true;
    return TSDB_CODE_SUCCESS;
  }

  if (!pOpt->withR) {
    return TSDB_CODE_SUCCESS;
  }

  // Route to copy mode if --mode copy is specified
  if (pOpt->hasMode && strcmp(pOpt->mode, "copy") == 0) {
    // Reject force-mode-only flags that would be silently ignored
    if (pOpt->hasBackupPath) {
      printf("--backup-path cannot be used with --mode copy\n");
      return TSDB_CODE_INVALID_PARA;
    }
    if (pOpt->vnodeOpt.metaOpt.enabled || pOpt->vnodeOpt.tsdbOpt.enabled || pOpt->vnodeOpt.walOpt.enabled) {
      printf("--repair-target cannot be used with --mode copy\n");
      return TSDB_CODE_INVALID_PARA;
    }
    if (!pOpt->hasNodeType || strcmp(pOpt->nodeType, "vnode") != 0) {
      printf("--mode copy requires --node-type vnode\n");
      return TSDB_CODE_INVALID_PARA;
    }
    if (global.repairOpt.copyOpt.sourceCfg[0] == '\0') {
      printf("--mode copy requires --source-cfg\n");
      return TSDB_CODE_INVALID_PARA;
    }
    if (global.repairOpt.copyOpt.vnodeIds == NULL || taosArrayGetSize(global.repairOpt.copyOpt.vnodeIds) == 0) {
      printf("--mode copy requires --vnode\n");
      return TSDB_CODE_INVALID_PARA;
    }
    global.runCopyMode = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = dmValidateRepairOption();
  if (code == TSDB_CODE_SUCCESS) {
    global.runRepairFlow = true;
    return TSDB_CODE_SUCCESS;
  }

  if (code == TSDB_CODE_OPS_NOT_SUPPORT) {
    return 1;
  }

  return code;
}

bool dmRepairFlowEnabled() { return global.runRepairFlow; }

bool dmRepairNodeTypeIsVnode() { return memcmp(global.repairOpt.nodeType, "vnode", sizeof("vnode")) == 0; }

bool dmRepairModeIsForce() { return memcmp(global.repairOpt.mode, "force", sizeof("force")) == 0; }

bool dmRepairHasBackupPath() { return global.repairOpt.hasBackupPath; }

const char *dmRepairBackupPath() { return global.repairOpt.backupPath; }

const SRepairMetaVnodeOpt *dmRepairGetMetaVnodeOpt(int32_t vnodeId) {
  if (global.repairOpt.vnodeOpt.metaOpt.pByVnode == NULL) {
    return NULL;
  }

  return taosHashGet(global.repairOpt.vnodeOpt.metaOpt.pByVnode, &vnodeId, sizeof(vnodeId));
}

bool dmRepairNeedTsdbRepair(int32_t vnodeId) {
  if (global.repairOpt.vnodeOpt.tsdbOpt.pByVnode == NULL) {
    return false;
  }

  return taosHashGet(global.repairOpt.vnodeOpt.tsdbOpt.pByVnode, &vnodeId, sizeof(vnodeId)) != NULL;
}

const SRepairTsdbFileOpt *dmRepairGetTsdbFileOpt(int32_t vnodeId, int32_t fileId) {
  if (global.repairOpt.vnodeOpt.tsdbOpt.pByVnode == NULL) {
    return NULL;
  }

  SRepairTsdbVnodeOpt *pVnodeOpt = taosHashGet(global.repairOpt.vnodeOpt.tsdbOpt.pByVnode, &vnodeId, sizeof(vnodeId));
  if (pVnodeOpt == NULL || pVnodeOpt->pByFileId == NULL) {
    return (pVnodeOpt != NULL && pVnodeOpt->allFiles) ? &pVnodeOpt->allFileOpt : NULL;
  }

  const SRepairTsdbFileOpt *pFileOpt = taosHashGet(pVnodeOpt->pByFileId, &fileId, sizeof(fileId));
  if (pFileOpt != NULL) {
    return pFileOpt;
  }

  return pVnodeOpt->allFiles ? &pVnodeOpt->allFileOpt : NULL;
}

bool dmRepairNeedWalRepair(int32_t vnodeId) {
  if (global.repairOpt.vnodeOpt.walOpt.pByVnode == NULL) {
    return false;
  }

  return taosHashGet(global.repairOpt.vnodeOpt.walOpt.pByVnode, &vnodeId, sizeof(vnodeId)) != NULL;
}

static int32_t dmFinalizeRestoreOption(void) {
  SDmRestoreOption *pOpt = &global.restoreOpt;
  bool hasRestoreArgs = pOpt->backupChainPath[0] != '\0' || pOpt->lastBackupId != 0 || pOpt->dbName[0] != '\0' ||
                         pOpt->hasVerify || pOpt->verbose || pOpt->hasPassword || pOpt->parallel != 0;

  if (hasRestoreArgs && !pOpt->enabled) {
    printf("restore options must be used with '--restore'\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (!pOpt->enabled || global.printHelp) {
    return TSDB_CODE_SUCCESS;
  }
  if (global.repairOpt.withR) {
    printf("--restore cannot be used with '-r'\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (pOpt->backupChainPath[0] == '\0') {
    printf("--restore requires a backup chain path\n");
    return TSDB_CODE_INVALID_PARA;
  }
  if (pOpt->parallel == 0) {
    pOpt->parallel = 1;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t dmSplitMarkerPath(char *path, size_t size) {
  int written = snprintf(path, size, "%s%s.offline-split-in-progress", tsDataDir, TD_DIRSEP);
  return written < 0 || (size_t)written >= size ? TSDB_CODE_OUT_OF_RANGE : 0;
}

static int32_t dmWriteSplitMarker(int32_t vgId) {
  char path[PATH_MAX] = {0};
  int32_t code = dmSplitMarkerPath(path, sizeof(path));
  if (code != 0) return code;
  TdFilePtr file = taosOpenFile(path, TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE | TD_FILE_NOFOLLOW);
  if (file == NULL) return terrno;
  char message[128] = {0};
  int length = snprintf(message, sizeof(message), "offline split vgId:%d in progress\n", vgId);
  if (taosWriteFile(file, message, length) != length) code = terrno != 0 ? terrno : TSDB_CODE_FAILED;
  if (code == 0) code = taosFsyncFile(file);
  int32_t closeCode = taosCloseFile(&file);
  if (code == 0) code = closeCode;
  if (code == 0) code = taosFsyncDirectory(tsDataDir);
  return code;
}

static int32_t dmRemoveSplitMarker(void) {
  char path[PATH_MAX] = {0};
  int32_t code = dmSplitMarkerPath(path, sizeof(path));
  if (code == 0) code = taosRemoveFile(path);
  if (code == 0) code = taosFsyncDirectory(tsDataDir);
  return code;
}

static int32_t dmOfflineSplit(int32_t vgId) {
#if !defined(LINUX)
  dError("offline split is not supported on this platform");
  return TSDB_CODE_OPS_NOT_SUPPORT;
#endif
  if (tsDiskCfgNum > 1) return TSDB_CODE_OPS_NOT_SUPPORT;
  int32_t code = 0;
  SDiskCfg fallbackDisk = {.level = 0, .primary = 1};
  tstrncpy(fallbackDisk.dir, tsDataDir, sizeof(fallbackDisk.dir));
  SDiskCfg *disks = tsDiskCfgNum > 0 ? tsDiskCfg : &fallbackDisk;
  int32_t diskCount = tsDiskCfgNum > 0 ? tsDiskCfgNum : 1;
  STfs *sourceTfs = NULL;
  code = tfsOpen(disks, diskCount, &sourceTfs);
  if (code != 0) {
    dError("offline split failed to open source disk layout: %s", tstrerror(code));
    return code;
  }
  bool singleDisk = tfsIsSingleDiskLayout(sourceTfs);
  tfsClose(sourceTfs);
  if (!singleDisk) {
    dError("offline split requires exactly one level-0 disk");
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }
  SMndOfflineSplit *handle = NULL;
  SMndOfflineSplitPlan plan = {0};
  STfs *stageTfs[2] = {NULL, NULL};
  bool stageCreated[2] = {false, false};
  bool vnodeInitialized = false;
  bool committed = false;
  char mnodePath[PATH_MAX], vnodeDir[PATH_MAX], sourcePath[PATH_MAX];
  char stageRoot[2][PATH_MAX], stageVnode[2][PATH_MAX], stageSource[2][PATH_MAX];
  char stageResult[2][PATH_MAX], finalPath[2][PATH_MAX], sourceRel[64], destRel[2][64];
  int firstId = 0, secondId = 0;
  if (snprintf(mnodePath, sizeof(mnodePath), "%s%smnode", tsDataDir, TD_DIRSEP) >= sizeof(mnodePath) ||
      snprintf(vnodeDir, sizeof(vnodeDir), "%s%svnode", tsDataDir, TD_DIRSEP) >= sizeof(vnodeDir) ||
      snprintf(sourcePath, sizeof(sourcePath), "%s%svnode%d", vnodeDir, TD_DIRSEP, vgId) >= sizeof(sourcePath)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  code = dmWriteSplitMarker(vgId);
  if (code != 0) goto done;
  code = mndOfflineSplitPrepare(mnodePath, vgId, &handle, &plan);
  if (code != 0) goto done;
  code = vnodeInit(NULL);
  if (code != 0) {
    dError("offline split failed to initialize vnode: %s", tstrerror(code));
    goto done;
  }
  vnodeInitialized = true;
  firstId = plan.leftVgId;
  secondId = plan.rightVgId;
  if (firstId <= 0 || secondId <= 0 || firstId == secondId || firstId == vgId || secondId == vgId) {
    code = TSDB_CODE_INVALID_CFG;
    dError("offline split returned invalid target vgroup ids: source:%d left:%d right:%d", vgId, firstId, secondId);
    goto done;
  }
  int ids[2] = {firstId, secondId};
  int sourceRelLen = snprintf(sourceRel, sizeof(sourceRel), "vnode%svnode%d", TD_DIRSEP, vgId);
  if (sourceRelLen < 0 || sourceRelLen >= sizeof(sourceRel)) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto done;
  }
  for (int index = 0; index < 2; ++index) {
    if (snprintf(stageRoot[index], sizeof(stageRoot[index]), "%s%s.offline-split-%d-%d", tsDataDir, TD_DIRSEP,
                 vgId, index) >= sizeof(stageRoot[index]) ||
        snprintf(stageVnode[index], sizeof(stageVnode[index]), "%s%svnode", stageRoot[index], TD_DIRSEP) >= sizeof(stageVnode[index]) ||
        snprintf(stageSource[index], sizeof(stageSource[index]), "%s%svnode%d", stageVnode[index], TD_DIRSEP, vgId) >= sizeof(stageSource[index]) ||
        snprintf(stageResult[index], sizeof(stageResult[index]), "%s%svnode%d", stageVnode[index], TD_DIRSEP, ids[index]) >= sizeof(stageResult[index]) ||
        snprintf(finalPath[index], sizeof(finalPath[index]), "%s%svnode%d", vnodeDir, TD_DIRSEP, ids[index]) >= sizeof(finalPath[index])) {
      code = TSDB_CODE_OUT_OF_RANGE;
      goto done;
    }
    int destRelLen = snprintf(destRel[index], sizeof(destRel[index]), "vnode%svnode%d", TD_DIRSEP, ids[index]);
    if (destRelLen < 0 || destRelLen >= sizeof(destRel[index])) {
      code = TSDB_CODE_OUT_OF_RANGE;
      goto done;
    }
    if (taosCheckExistFile(finalPath[index])) { code = TSDB_CODE_INVALID_CFG; goto done; }
    code = taosMkDirExclusive(stageRoot[index]);
    if (code != 0) goto done;
    stageCreated[index] = true;
    code = taosMkDirExclusive(stageVnode[index]);
    if (code != 0) goto done;
    code = vmOfflineCopyVnode(sourcePath, stageSource[index]);
    if (code != 0) goto done;
    SDiskCfg cfg = {.level = 0, .primary = 1};
    tstrncpy(cfg.dir, stageRoot[index], sizeof(cfg.dir));
    code = tfsOpen(&cfg, 1, &stageTfs[index]);
    if (code != 0) goto done;
    SAlterVnodeHashRangeReq req = {.srcVgId = vgId, .dstVgId = ids[index],
        .hashBegin = index == 0 ? plan.hashBegin : plan.hashMiddle + 1,
        .hashEnd = index == 0 ? plan.hashMiddle : plan.hashEnd};
    code = vnodeOfflineSplitMaterialize(sourceRel, destRel[index], &req, plan.hashBegin, plan.hashEnd, 0,
                                        stageTfs[index]);
    if (code != 0) goto done;
    tfsClose(stageTfs[index]);
    stageTfs[index] = NULL;
    code = taosFsyncDirTreeNoFollow(stageResult[index]);
    if (code != 0) goto done;
    code = taosFsyncDirectory(stageVnode[index]);
    if (code != 0) goto done;
  }
  for (int index = 0; index < 2; ++index) {
    code = taosRenameDirNoReplace(stageResult[index], finalPath[index]);
    if (code != 0) goto done;
    code = taosFsyncDirectory(vnodeDir);
    if (code != 0) goto done;
  }
  code = mndOfflineSplitCommit(handle);
  if (code != 0) goto done;
  code = vmOfflineSplitVnodeList(vnodeDir, vgId, firstId, secondId);
  if (code == 0) code = taosFsyncDirectory(vnodeDir);
  if (code != 0) goto done;
  committed = true;
  code = taosRemovePrivateDir(sourcePath);
  if (code == 0) code = taosFsyncDirectory(vnodeDir);
done:
  for (int index = 0; index < 2; ++index) if (stageTfs[index] != NULL) tfsClose(stageTfs[index]);
  mndOfflineSplitClose(handle);
  if (vnodeInitialized) vnodeCleanup();
  for (int index = 0; index < 2; ++index) {
    if (stageCreated[index]) {
      int32_t cleanupCode = taosRemovePrivateDir(stageRoot[index]);
      if (cleanupCode != 0) {
        dError("offline split failed to remove staging directory %s: %s", stageRoot[index], tstrerror(cleanupCode));
        if (code == 0) code = cleanupCode;
      }
    }
  }
  if (committed && code != 0) dError("offline split published metadata but failed to remove old vnode");
  if (code == 0) code = taosFsyncDirectory(tsDataDir);
  if (code == 0) code = dmRemoveSplitMarker();
  if (code != 0) {
    dError("offline split vgId:%d failed with code:%d (%s)", vgId, code, tstrerror(code));
    printf("offline split failed: %s; restore the complete backup before starting taosd\n", tstrerror(code));
    if (code == TSDB_CODE_VND_OFFLINE_SPLIT_WAL_VERSION_MISMATCH) {
      const char *recovery =
          "For this error, restore the complete backup taken before the split and start taosd. Stop all writes, "
          "execute FLUSH DATABASE successfully, stop taosd again, and take a new backup before retrying the split.";
      dError("offline split recovery: %s", recovery);
      printf("%s\n", recovery);
    }
  } else {
    dInfo("offline split vgId:%d completed, new vgIds:%d,%d", vgId, firstId, secondId);
    printf("offline split vgId:%d completed, new vgIds:%d,%d\n", vgId, firstId, secondId);
  }
  return code;
}

static int32_t dmParseSplitArgs(int32_t argc, char const *argv[]) {
  bool hasSplit = false;
  for (int32_t index = 1; index < argc; ++index) {
    if (strcmp(argv[index], "--split") == 0) hasSplit = true;
  }
  if (!hasSplit) return 0;

  bool hasConfig = false;
  bool parsedSplit = false;
  for (int32_t index = 1; index < argc; ++index) {
    if (strcmp(argv[index], "-c") == 0 && !hasConfig && index + 1 < argc &&
        argv[index + 1][0] != '-' && argv[index + 1][0] != '\0') {
      hasConfig = true;
      ++index;
      continue;
    }
    if (strcmp(argv[index], "--split") == 0 && !parsedSplit && index + 2 < argc &&
        strcmp(argv[index + 1], "vgroup") == 0) {
      const char *value = argv[index + 2];
      int64_t vgId = 0;
      if (*value == '\0') goto invalid;
      for (const char *digit = value; *digit != '\0'; ++digit) {
        if (*digit < '0' || *digit > '9') goto invalid;
        vgId = vgId * 10 + (*digit - '0');
        if (vgId > INT32_MAX) goto invalid;
      }
      if (vgId == 0) goto invalid;
      global.splitVgId = (int32_t)vgId;
      parsedSplit = true;
      index += 2;
      continue;
    }
    goto invalid;
  }
  return 0;

invalid:
  printf("invalid split arguments; use --split vgroup <positive vgroup id> [-c configDir]\n");
  return TSDB_CODE_INVALID_CFG;
}

static int32_t dmParseArgs(int32_t argc, char const *argv[]) {
  global.startTime = taosGetTimestampMs();
  memset(&global.repairOpt, 0, sizeof(global.repairOpt));
  memset(&global.restoreOpt, 0, sizeof(global.restoreOpt));
  global.restoreOpt.verify = 1;
  global.splitVgId = 0;

  int32_t splitCode = dmParseSplitArgs(argc, argv);
  if (splitCode != 0) return splitCode;

  int32_t cmdEnvIndex = 0;
  bool    hasOtherOptions = false;
  if (argc < 2) return 0;

  global.envCmd = taosMemoryMalloc((argc - 1) * sizeof(char *));
  if (global.envCmd == NULL) {
    return terrno;
  }
  memset(global.envCmd, 0, (argc - 1) * sizeof(char *));
  for (int32_t i = 1; i < argc; ++i) {
    if (strcmp(argv[i], "--split") == 0) {
      // dmParseSplitArgs already validated the complete split invocation and rejects
      // options other than -c. This loop skips its operands but still parses -c;
      // revisit hasOtherOptions and the finalizers if split combinations are expanded.
      i += 2;
      continue;
    }
    bool    optionParsed = false;
    int32_t code =
        dmParseRewriteEndpointsOption(argc, argv, &i, &optionParsed);
    if (code != 0) {
      return code;
    }
    if (optionParsed) {
      continue;
    }
    if (strcmp(argv[i], "-c") != 0 && strcmp(argv[i], "-h") != 0 &&
        strcmp(argv[i], "--help") != 0 && strcmp(argv[i], "--usage") != 0 &&
        strcmp(argv[i], "-?") != 0) {
      hasOtherOptions = true;
    }
#ifdef TD_ENTERPRISE
    code = dmParseRestoreOption(argc, argv, &i, &optionParsed);
    if (code != 0) {
      return code;
    }
    if (optionParsed) {
      continue;
    }
#endif

    code = dmParseRepairOption(argc, argv, &i, &optionParsed);
    if (code != 0) {
      return code;
    }
    if (optionParsed) {
      continue;
    }

    if (strcmp(argv[i], "-c") == 0) {
      if (i < argc - 1 && argv[i + 1][0] != '-' &&
          argv[i + 1][0] != '\0') {
        if (strlen(argv[++i]) >= PATH_MAX) {
          printf("config file path overflow");
          return TSDB_CODE_INVALID_CFG;
        }
        tstrncpy(configDir, argv[i], PATH_MAX);
      } else {
        printf("'-c' requires a parameter, default is %s\n", configDir);
        return TSDB_CODE_INVALID_CFG;
      }
    } else if (strcmp(argv[i], "-a") == 0) {
      if (i < argc - 1) {
        if (strlen(argv[++i]) >= PATH_MAX) {
          printf("apollo url overflow");
          return TSDB_CODE_INVALID_CFG;
        }
        tstrncpy(global.apolloUrl, argv[i], PATH_MAX);
      } else {
        printf("'-a' requires a parameter\n");
        return TSDB_CODE_INVALID_CFG;
      }
    } else if (strcmp(argv[i], "-s") == 0) {
      global.dumpSdb = true;
    } else if (strcmp(argv[i], "-dTxn") == 0) {
      global.deleteTrans = true;
    } else if (strcmp(argv[i], "-fMnode") == 0) {
      global.flushMnode = true;
    } else if (strcmp(argv[i], "-mSdb") == 0) {
      global.modifySdb = true;
      if (i < argc - 1) {
        i++;
        if (strlen(argv[i]) >= PATH_MAX) {
          printf("sdb.json file path is too long\n");
          return TSDB_CODE_INVALID_CFG;
        }
        tstrncpy(global.sdbJsonFile, argv[i], PATH_MAX);
      } else {
        printf("'-mSdb' requires sdb.json file path\n");
        return TSDB_CODE_INVALID_CFG;
      }
    } else if (strcmp(argv[i], "-r") == 0) {
      global.repairOpt.withR = true;
    } else if (strcmp(argv[i], "-E") == 0) {
      if (i < argc - 1) {
        if (strlen(argv[++i]) >= PATH_MAX) {
          printf("env file path overflow");
          return TSDB_CODE_INVALID_CFG;
        }
        tstrncpy(global.envFile, argv[i], PATH_MAX);
      } else {
        printf("'-E' requires a parameter\n");
        return TSDB_CODE_INVALID_CFG;
      }
    } else if (strcmp(argv[i], "-k") == 0) {
      global.generateGrant = true;
    } else if (taosStrncasecmp(argv[i], "--SoD=", 6) == 0) {
      if (taosStrncasecmp(argv[i], "--SoD=mandatory", 16) == 0) {
        tsSodEnforceMode = 1;
      } else {
        printf("'%s' has invalid value, only '--SoD=mandatory' is supported\n", argv[i]);
        return TSDB_CODE_INVALID_CFG;
      }
#if defined(LINUX)
    } else if (strcmp(argv[i], "-o") == 0 || strcmp(argv[i], "--log-output") == 0 ||
               strncmp(argv[i], "--log-output=", 13) == 0) {
      if ((i < argc - 1) || ((i == argc - 1) && strncmp(argv[i], "--log-output=", 13) == 0)) {
        int32_t     klen = strlen(argv[i]);
        int32_t     vlen = klen < 13 ? strlen(argv[++i]) : klen - 13;
        const char *val = argv[i];
        if (klen >= 13) val += 13;
        if (vlen <= 0 || vlen >= PATH_MAX) {
          printf("failed to set log output since invalid vlen:%d, valid range: [1, %d)\n", vlen, PATH_MAX);
          return TSDB_CODE_INVALID_CFG;
        }
        tsLogOutput = taosMemoryMalloc(PATH_MAX);
        if (!tsLogOutput) {
          printf("failed to set log output: '%s' since %s\n", val, tstrerror(terrno));
          return terrno;
        }
        if (taosExpandDir(val, tsLogOutput, PATH_MAX) != 0) {
          printf("failed to expand log output: '%s' since %s\n", val, tstrerror(terrno));
          return terrno;
        }
      } else {
        printf("'%s' requires a parameter\n", argv[i]);
        return TSDB_CODE_INVALID_CFG;
      }
#endif
    } else if (strcmp(argv[i], "-y") == 0) {
      global.generateCode = true;
      if (i < argc - 1) {
        int32_t len = strlen(argv[++i]);
        if (len < ENCRYPT_KEY_LEN_MIN) {
          printf("ERROR: Encrypt key should be at least %d characters\n", ENCRYPT_KEY_LEN_MIN);
          return TSDB_CODE_INVALID_CFG;
        }
        if (len > ENCRYPT_KEY_LEN) {
          printf("ERROR: Encrypt key overflow, it should be at most %d characters\n", ENCRYPT_KEY_LEN);
          return TSDB_CODE_INVALID_CFG;
        }
        tstrncpy(global.encryptKey, argv[i], ENCRYPT_KEY_LEN + 1);
      } else {
        printf("'-y' requires a parameter\n");
        return TSDB_CODE_INVALID_CFG;
      }
    } else if (strcmp(argv[i], "-C") == 0) {
      global.dumpConfig = true;
    } else if (strcmp(argv[i], "-V") == 0 || strcmp(argv[i], "--version") == 0) {
      global.printVersion = true;
#ifdef WINDOWS
    } else if (strcmp(argv[i], "--win_service") == 0) {
      global.winServiceMode = true;
#endif
    } else if (strcmp(argv[i], "-e") == 0) {
      global.envCmd[cmdEnvIndex] = argv[++i];
      cmdEnvIndex++;
    } else if (strcmp(argv[i], "-dm") == 0) {
      global.memDbg = true;
#ifdef USE_SHARED_STORAGE
    } else if (strcmp(argv[i], "--checkss") == 0) {
      global.checkSs = true;
#endif
    } else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "--usage") == 0 ||
               strcmp(argv[i], "-?") == 0) {
      global.printHelp = true;
    } else {
      printf("taosd: invalid option: %s\n", argv[i]);
      printf("Try `taosd --help' or `taosd --usage' for more information.\n");
      return TSDB_CODE_INVALID_CFG;
    }
  }

  int32_t rewriteCode = dmFinalizeRewriteEndpointsOption(hasOtherOptions);
  if (rewriteCode != 0) {
    return rewriteCode;
  }

#ifdef TD_ENTERPRISE
  int32_t code = dmFinalizeRestoreOption();
  if (code != 0) {
    return code;
  }
#endif

  return dmFinalizeRepairOption();
}

static void dmPrintArgs(int32_t argc, char const *argv[]) {
  char path[1024] = {0};
  taosGetCwd(path, sizeof(path));

  char args[1024] = {0};
  if (argc > 0) {
    int32_t arglen = snprintf(args, sizeof(args), "%s", argv[0]);
    for (int32_t i = 1; i < argc; ++i) {
      arglen = arglen + snprintf(args + arglen, sizeof(args) - arglen, " %s", argv[i]);
    }
  }

  dInfo("startup path:%s args:%s", path, args);
}

static void dmGenerateGrant() { mndGenerateMachineCode(); }

static void dmPrintVersion() {
  printf("%s\n%sd version: %s compatible_version: %s\n", TD_PRODUCT_NAME, CUS_PROMPT, td_version,
         td_compatible_version);
  printf("git: %s\n", td_gitinfo);
#ifdef TD_ENTERPRISE
  printf("gitOfInternal: %s\n", td_gitinfoOfInternal);
#endif
  printf("build: %s\n", td_buildinfo);
}

static void dmPrintHelp() {
  char indent[] = "  ";
  printf("Usage: %sd [OPTION...] \n\n", CUS_PROMPT);
  printf("%s%s%s%s\n", indent, "-a,", indent, DM_APOLLO_URL);
  printf("%s%s%s%s\n", indent, "-c,", indent, DM_CFG_DIR);
  printf("%s%s%s%s\n", indent, "-s,", indent, DM_SDB_INFO);
  printf("%s%s%s%s\n", indent, "-C,", indent, DM_DMP_CFG);
  printf("%s%s%s%s\n", indent, "-e,", indent, DM_ENV_CMD);
  printf("%s%s%s%s\n", indent, "-E,", indent, DM_ENV_FILE);
  printf("%s%s%s%s\n", indent, "-r,", indent, DM_REPAIR_MODE);
  printf("%s--split vgroup <vgid>  split a vgroup offline\n", indent);
  printf("%s%s%s%s\n", indent, "--rewrite-endpoints-precheck DIR --map 'oldFQDN:oldPort=newFQDN:newPort' [--map ...]",
         indent, DM_REWRITE_PRECHECK);
  printf("%s%s%s%s\n", indent, "--rewrite-endpoints-apply DIR", indent, DM_REWRITE_APPLY);
#ifdef TD_ENTERPRISE
  printf("%s%s%s%s\n", indent, "--restore PATH [--password PASSWORD] [--verify=0|1|2] [--parallel N]", indent, DM_RESTORE);
#endif
  printf("%s%s%s%s\n", indent, "-k,", indent, DM_MACHINE_CODE);
#if defined(LINUX)
  printf("%s%s%s%s\n", indent, "-o, --log-output=OUTPUT", indent, DM_LOG_OUTPUT);
#endif
  printf("%s%s%s%s\n", indent, "--SoD=mandatory", indent, DM_SOD_ENFORCE);
  printf("%s%s%s%s\n", indent, "-y,", indent, DM_SET_ENCRYPTKEY);
  printf("%s%s%s%s\n", indent, "-dm,", indent, DM_MEM_DBG);
  printf("%s%s%s%s\n", indent, "-V,", indent, DM_VERSION);

  printf("\n\nReport bugs to %s.\n", DM_EMAIL);
}

static void dmPrintRepairHelp() {
  printf("Usage:\n");
  printf("  Force mode (in-place repair):\n");
  printf("    %sd -r --mode force --node-type vnode [--backup-path PATH]\n", CUS_PROMPT);
  printf("              --repair-target TARGET [--repair-target TARGET]...\n\n");

  printf("  Copy mode (copy vnode data from a source cluster):\n");
  printf("    %sd -r --mode copy --node-type vnode --source-cfg PATH\n", CUS_PROMPT);
  printf("              [--source-host HOST] --vnode ID[,ID]...\n\n");

  printf("Common options\n");
  printf("  --node-type: vnode (only)\n");
  printf("  --mode:      force | copy\n\n");

  printf("Force mode options\n");
  printf("  --backup-path:    optional global backup root\n");
  printf("  --repair-target:  <file-type>:<key>=<value>[:<key>=<value>]...\n\n");

  printf("Copy mode options\n");
  printf("  --source-cfg:     path to the source cluster taos.cfg\n");
  printf("  --source-host:    SSH host for remote source (omit for local copy)\n");
  printf("  --vnode:          comma-separated list of vnode IDs to copy\n\n");

  printf("Supported force-mode targets\n");
  printf("  meta:vnode=<id>[:strategy=from_uid|from_redo]\n");
  printf("  tsdb:vnode=<id>:fileid=<id|*>[:strategy=drop_invalid_only|head_only_rebuild|full_rebuild]\n");
  printf("  wal:vnode=<id>\n");
}

static void dmDumpCfg() {
  SConfig *pCfg = taosGetCfg();
  cfgDumpCfg(pCfg, 0, true);
}

#ifdef USE_SHARED_STORAGE
static int32_t dmCheckSs() {
  int32_t code = 0;
  (void)printf("\n");

  if (!tsSsEnabled) {
    printf("shared storage is disabled (ssEnabled is 0), please enable it and try again.\n");
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  code = tssInit();
  if (code != 0) {
    printf("failed to initialize shared storage, error code=%d.\n", code);
    return code;
  }

  code = tssCreateDefaultInstance();
  if (code != 0) {
    printf("failed to create default shared storage instance, error code=%d.\n", code);
    (void)tssUninit();
    return code;
  }

  (void)printf("shared storage configuration\n");
  (void)printf("=================================================================\n");
  tssPrintDefaultConfig();
  (void)printf("=================================================================\n");
  code = tssCheckDefaultInstance(0);
  (void)printf("=================================================================\n");

  if (code == TSDB_CODE_SUCCESS) {
    printf("shared storage configuration check finished successfully.\n");
  } else {
    printf("shared storage configuration check finished with error.\n");
  }

  (void)tssCloseDefaultInstance();
  (void)tssUninit();

  return code;
}
#endif

static int32_t dmInitLog() {
  const char *logName = CUS_PROMPT "dlog";

  if (global.restoreOpt.enabled && !global.restoreOpt.verbose) {
    taosMemoryFreeClear(tsLogOutput);
    tsLogOutput = taosStrdup("/dev/null");
    if (tsLogOutput == NULL) {
      return terrno;
    }
  }

  TAOS_CHECK_RETURN(taosInitLogOutput(&logName));

  return taosCreateLog(logName, 1, configDir, global.envCmd, global.envFile, global.apolloUrl, global.pArgs, 0);
}

static void taosCleanupTransientArgs() {
  if (global.envCmd != NULL) taosMemoryFreeClear(global.envCmd);
}

static void taosCleanupRepairArgs() {
  dmCleanupRepairOption(&global.repairOpt);
  if (global.repairOpt.copyOpt.vnodeIds != NULL) {
    taosArrayDestroy(global.repairOpt.copyOpt.vnodeIds);
    global.repairOpt.copyOpt.vnodeIds = NULL;
  }
}

static void taosCleanupArgs() {
  taosCleanupTransientArgs();
  taosCleanupRepairArgs();
  taosArrayDestroy(global.rewriteEndpointsOpt.pMappings);
  memset(&global.rewriteEndpointsOpt, 0, sizeof(global.rewriteEndpointsOpt));
}

#ifdef DM_MAIN_TESTING
int32_t dmTestParseArgs(int32_t argc, char const *argv[]) { return dmParseArgs(argc, argv); }
int32_t dmTestFinalizeRepairOption(void) { return dmFinalizeRepairOption(); }
void    dmTestCleanupTransientArgs(void) { taosCleanupTransientArgs(); }
void    dmTestCleanupRepairArgs(void) { taosCleanupRepairArgs(); }
void    dmTestResetState(void) {
  taosCleanupArgs();
  memset(&global.repairOpt, 0, sizeof(global.repairOpt));
  global.runRepairFlow = false;
  global.printHelp = false;
  global.printRepairHelp = false;
  global.splitVgId = 0;
  memset(&global.restoreOpt, 0, sizeof(global.restoreOpt));
}
#endif

#ifdef TAOSD_INTEGRATED
int dmStartDaemon(int argc, char const *argv[]) {
#else
int main(int argc, char const *argv[]) {
#endif
  int32_t code = 0;
#ifdef TD_JEMALLOC_ENABLED
  bool jeBackgroundThread = true;
  mallctl("background_thread", NULL, NULL, &jeBackgroundThread, sizeof(bool));
#endif
  if (!taosCheckSystemIsLittleEnd()) {
    printf("failed to start since on non-little-end machines\n");
    return -1;
  }

  if ((code = dmParseArgs(argc, argv)) != 0) {
    // printf("failed to start since parse args error\n");
    taosCleanupArgs();
    return code;
  }

#ifdef WINDOWS
  int mainWindows(int argc, char **argv);
  if (global.winServiceMode) {
    stratWindowsService(mainWindows);
  } else {
    return mainWindows(argc, argv);
  }
  return 0;
}
int mainWindows(int argc, char **argv) {
  int32_t code = 0;
#endif

  if (global.generateGrant) {
    dmGenerateGrant();
    taosCleanupArgs();
    return 0;
  }

  if (global.printRepairHelp) {
    dmPrintRepairHelp();
    taosCleanupArgs();
    return 0;
  }

  if (global.printHelp) {
    dmPrintHelp();
    taosCleanupArgs();
    return 0;
  }

  if (global.printVersion) {
    dmPrintVersion();
    taosCleanupArgs();
    return 0;
  }

  if (global.rewriteEndpointsOpt.mode != DM_REWRITE_ENDPOINTS_NONE) {
    if (global.rewriteEndpointsOpt.mode == DM_REWRITE_ENDPOINTS_PRECHECK) {
      code = dmRewriteEndpointsPrecheck(configDir, &global.rewriteEndpointsOpt);
    } else {
      code = dmRewriteEndpointsApply(configDir, &global.rewriteEndpointsOpt);
    }
    taosCleanupArgs();
    return code == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
  }

#if defined(LINUX)
  if (global.memDbg) {
    code = taosMemoryDbgInit();
    if (code) {
      printf("failed to init memory dbg, error:%s\n", tstrerror(code));
      return code;
    }
    tsAsyncLog = false;
    printf("memory dbg enabled\n");
  }
#endif
  if (global.generateCode) {
    bool toLogFile = false;
    if ((code = taosReadDataFolder(configDir, global.envCmd, global.envFile, global.apolloUrl, global.pArgs)) != 0) {
      encryptError("failed to generate encrypt code since dataDir cannot be set from the config file, reason:%s",
                   tstrerror(code));
      return code;
    };
    TdFilePtr pFile;
    if ((code = dmCheckRunning(tsDataDir, &pFile)) != 0) {
      encryptError("failed to generate encrypt code since taosd is running, please stop it first, reason:%s",
                   tstrerror(code));
      return code;
    }
    int ret = dmUpdateEncryptKey(global.encryptKey, toLogFile);
    if (taosCloseFile(&pFile) != 0) {
      encryptError("failed to close file:%p", pFile);
    }
    taosCloseLog();
    taosCleanupArgs();
    return ret;
  }

  // Every file the engine creates asks for its own mode (see taosOpenFileNotStream), so this mask is only a
  // backstop for the file creation that is not ours: the fopen-based stream files and the libraries taosd links
  // against, such as the RocksDB cache. It is tightened, never loosened, so an operator who already runs with a
  // stricter mask keeps it. Doing this in the daemon rather than in the shared log code is deliberate: the log
  // code also runs inside client processes, and a library must not change the umask of the process that
  // loaded it.
  int32_t oldMask = taosUmaskFile(0022);
  TAOS_UNUSED(taosUmaskFile(oldMask | 0022));

  if ((code = dmInitLog()) != 0) {
    printf("failed to start since init log error\n");
    taosCleanupArgs();
    return code;
  }

  dmPrintArgs(argc, argv);
  if ((code = taosPreLoadCfg(configDir, global.envCmd, global.envFile, global.apolloUrl, global.pArgs, 0)) != 0) {
    dError("failed to start since pre load config error");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }

  if ((code = dmGetEncryptKey()) != 0) {
    dError("failed to start since failed to get encrypt key");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  };

  if ((code = tryLoadCfgFromDataDir(tsCfg)) != 0) {
    dError("failed to start since try load config from data dir error");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }

  if ((code = taosApplyCfg(configDir, global.envCmd, global.envFile, global.apolloUrl, global.pArgs, 0)) != 0) {
    dError("failed to start since apply config error");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }

  char splitMarker[PATH_MAX] = {0};
  code = dmSplitMarkerPath(splitMarker, sizeof(splitMarker));
  if (code != 0 || taosCheckExistFile(splitMarker)) {
    printf("offline split was interrupted; restore the complete backup before starting taosd\n");
    dError("offline split marker exists or cannot be checked: %s", splitMarker);
    taosCloseLog();
    taosCleanupArgs();
    return EXIT_FAILURE;
  }

  if ((code = dmRewriteEndpointsCheckLeftovers(configDir)) != 0) {
    dError("failed to start since an endpoint rewrite backup was left behind");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }

  if ((code = taosMemoryPoolInit(qWorkerRetireJobs, qWorkerRetireJob)) != 0) {
    dError("failed to init memPool, error:0x%x", code);
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }

#ifndef DISALLOW_NCHAR_WITHOUT_ICONV
  void *charsetCxt = taosConvInit(tsCharset);
  if (charsetCxt == NULL) {
    dError("failed to init conv");
    taosCloseLog();
    taosCleanupArgs();
    return code;
  }
  atomic_store_ptr(&tsCharsetCxt, charsetCxt);
#endif

#ifdef USE_SHARED_STORAGE
  if (global.checkSs) {
    code = dmCheckSs();
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return code;
  }
#endif

  if (global.dumpConfig) {
    dmDumpCfg();
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return 0;
  }

  if (global.dumpSdb) {
    int32_t code = 0;
    tsSkipKeyCheckMode = true;  // Set global flag to skip key check mode
    TAOS_CHECK_RETURN(mndDumpSdb());
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return 0;
  }

  if (global.deleteTrans) {
    int32_t   code = 0;
    TdFilePtr pFile;
    if ((code = dmCheckRunning(tsDataDir, &pFile)) != 0) {
      printf("failed to generate encrypt code since taosd is running, please stop it first, reason:%s",
             tstrerror(code));
      return code;
    }

    TAOS_CHECK_RETURN(mndDeleteTrans());
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return 0;
  }

  if (global.modifySdb) {
    int32_t   code = 0;
    TdFilePtr pFile;
    if ((code = dmCheckRunning(tsDataDir, &pFile)) != 0) {
      printf("failed to modify sdb since taosd is running, please stop it first, reason:%s", tstrerror(code));
      return code;
    }

    TAOS_CHECK_RETURN(mndModifySdb(global.sdbJsonFile));
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return 0;
  }

#ifdef TD_ENTERPRISE
  if (global.restoreOpt.enabled) {
    TdFilePtr pFile = NULL;
    if ((code = dmCheckRunning(tsDataDir, &pFile)) != 0) {
      printf("failed to restore because taosd is running, please stop it first, reason:%s\n", tstrerror(code));
    } else {
      code = dmRestoreFromBackupChain(&global.restoreOpt);
      int32_t closeCode = taosCloseFile(&pFile);
      if (closeCode != 0) {
        int32_t closeError = terrno != 0 ? terrno : TSDB_CODE_FAILED;
        printf("failed to release restore lock: %s\n", tstrerror(closeError));
        if (code == 0) code = closeError;
      }
    }
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return code == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
  }
#endif

  if (global.splitVgId != 0) {
    TdFilePtr lock = NULL;
    code = dmCheckRunning(tsDataDir, &lock);
    if (code != 0) {
      printf("failed to split vgroup %d: stop taosd first: %s\n", global.splitVgId, tstrerror(code));
      if (lock != NULL) {
        int32_t closeCode = taosCloseFile(&lock);
        if (closeCode != 0) {
          printf("failed to release split lock: %s\n", tstrerror(closeCode));
        }
      }
    } else {
      code = dmOfflineSplit(global.splitVgId);
      int32_t closeCode = taosCloseFile(&lock);
      if (closeCode != 0) {
        printf("failed to release split lock: %s\n", tstrerror(closeCode));
      }
    }
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return code == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
  }

  if (global.flushMnode) {
    int32_t   code = 0;
    TdFilePtr pFile;
    if ((code = dmCheckRunning(tsDataDir, &pFile)) != 0) {
      printf("failed to flush mnode since taosd is running, please stop it first, reason:%s", tstrerror(code));
      return code;
    }

    TAOS_CHECK_RETURN(mndFlushMnode());
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return 0;
  }

  if (global.runCopyMode) {
    code = dmRepairCopyMode(&global.repairOpt.copyOpt);
    taosCleanupCfg();
    taosCloseLog();
    taosCleanupArgs();
    taosConvDestroy();
    return code;
  }

  osSetProcPath(argc, (char **)argv);
  taosCleanupTransientArgs();

  if (tsEncryptExtDir[0] != '\0') {
#if defined(TD_ENTERPRISE) && defined(LINUX)
    if ((code = cryptLoadProviders()) != 0) {
      dError("failed to load encrypt providers since %s", tstrerror(code));
      taosCloseLog();
      taosCleanupRepairArgs();
      return code;
    }
#endif
  }

  if ((code = dmInit()) != 0) {
    if (code == TSDB_CODE_NOT_FOUND) {
      dError(
          "Initialization of dnode failed because your current operating system is not supported. For more information "
          "and supported platforms, please visit https://docs.taosdata.com/reference/supported/.");
    } else {
      dError("failed to init dnode since %s", tstrerror(code));
    }

    taosCleanupCfg();
    taosCloseLog();
    taosConvDestroy();
    taosCleanupRepairArgs();
    return code;
  }

  dInfo("start to init service");
  dmSetSignalHandle();

  code = dmRun();
  dInfo("shutting down the service");

  dmCleanup();
  taosCleanupRepairArgs();
  return code;
}
