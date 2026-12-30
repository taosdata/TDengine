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

#ifndef _TD_OS_ENV_H_
#define _TD_OS_ENV_H_

#include "osSysinfo.h"
#include "osTimezone.h"

#ifdef __cplusplus
extern "C" {
#endif

extern char            tsOsName[];
extern char            tsTimezoneStr[];
extern char            tsCharset[];
// Use atomic pointer access when reading or replacing the default context.
extern void           *tsCharsetCxt;
// Number of converter slot arrays kept resident by the charset cache (config
// "charsetCacheSize"). Charset names themselves are unlimited.
extern int32_t         tsCharsetCacheSize;
extern char            tsLocale[];
extern bool            tsEnableCoreFile;
extern int64_t         tsPageSizeKB;
extern int64_t         tsOpenMax;
extern int64_t         tsStreamMax;
extern float           tsNumOfCores;
extern int64_t         tsTotalMemoryKB;
extern char           *tsProcPath;
extern char            tsSIMDEnable;
extern char            tsSSE42Supported;
extern char            tsAVXSupported;
extern char            tsAVX2Supported;
extern char            tsFMASupported;
extern char 	       tsAVX512Supported;
extern char            tsAVX512Enable;
extern char            tsTagFilterCache;
extern char            tsStableTagFilterCache;

extern char configDir[];
extern char tsDataDir[];
extern char tsLogDir[];
extern char tsTempDir[];
extern char tsEncryptExtDir[];

extern SDiskSpace tsDataSpace;
extern SDiskSpace tsLogSpace;
extern SDiskSpace tsTempSpace;

int32_t osDefaultInit();
int32_t osUpdate();
void osCleanup();

bool osLogSpaceAvailable();
bool osDataSpaceAvailable();
bool osTempSpaceAvailable();

bool osLogSpaceSufficient();
bool osDataSpaceSufficient();
bool osTempSpaceSufficient();

int32_t osSetTimezone(const char *timezone);
void    osSetProcPath(int32_t argc, char **argv);

#ifdef __cplusplus
}
#endif

#endif /*_TD_OS_ENV_H_*/
