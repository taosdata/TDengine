REM Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
REM
REM SPDX-License-Identifier: AGPL-3.0-or-later
REM
REM This program is free software: you can use, redistribute, and/or modify
REM it under the terms of the GNU Affero General Public License, version 3
REM or later ("AGPL"), as published by the Free Software Foundation.
REM
REM This program is distributed in the hope that it will be useful, but WITHOUT
REM ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
REM FITNESS FOR A PARTICULAR PURPOSE.
REM
REM You should have received a copy of the GNU Affero General Public License
REM along with this program. If not, see <http://www.gnu.org/licenses/>.

@echo off

for /F %%a in ('echo prompt $E ^| cmd') do set "ESC=%%a"

if "%1" NEQ "" goto %1

:needAdmin

if exist C:\\TDengine\\data\\dnode\\dnodeCfg.json (
  echo The default data directory C:/TDengine/data contains old data of tdengine 2.x, please clear it before installing!
)

rem CI stops services before building and retains their registration.
if defined TD_STABILITY_INSTALL_DIR goto :install_files

rem // stop and delete service
mshta vbscript:createobject("shell.application").shellexecute("%~s0",":stop_delete","","runas",1)(window.close)

if exist %binary_dir%\\build\\bin\\taosadapter.exe (
    echo This might take a few moment to accomplish deleting service taosd/taosadapter ...
)

if exist %binary_dir%\\build\\bin\\taoskeeper.exe (
    echo This might take a few moment to accomplish deleting service taosd/taoskeeper ...
)

call :check_svc taosd
call :check_svc taosadapter
call :check_svc taoskeeper

:install_files
set source_dir=%2
set source_dir=%source_dir:/=\\%
set binary_dir=%3
set binary_dir=%binary_dir:/=\\%
set osType=%4
set verNumber=%5
set Enterprise=%6
set install_fq_runtime_libs=%TD_INSTALL_FQ_RUNTIME_LIBS%
set build_with_odbc=%TD_BUILD_WITH_ODBC%
set target_dir=C:\\TDengine

if defined TD_STABILITY_INSTALL_DIR (
    set "target_dir=%TD_STABILITY_INSTALL_DIR%"
    set "COPYCMD=/Y"
)
if not exist %target_dir% (
    mkdir %target_dir%
)
if not exist %target_dir%\\cfg (
    mkdir %target_dir%\\cfg
)
if not exist %target_dir%\\include (
    mkdir %target_dir%\\include
)
if not exist %target_dir%\\driver (
    mkdir %target_dir%\\driver
)
if not exist %target_dir%\\cfg\\taos.cfg (
    copy %source_dir%\\packaging\\cfg\\taos.cfg %target_dir%\\cfg\\taos.cfg > nul
)

if exist %binary_dir%\\test\\cfg\\taosadapter.toml (
    if not exist %target_dir%\\cfg\\taosadapter.toml (
        copy %binary_dir%\\test\\cfg\\taosadapter.toml %target_dir%\\cfg\\taosadapter.toml > nul
    )
)
if exist %binary_dir%\\test\\cfg\\taoskeeper.toml (
    if not exist %target_dir%\\cfg\\taoskeeper.toml (
        copy %binary_dir%\\test\\cfg\\taoskeeper.toml %target_dir%\\cfg\\taoskeeper.toml > nul
    )
)
copy %source_dir%\\include\\client\\taos.h %target_dir%\\include > nul
copy %source_dir%\\include\\util\\taoserror.h %target_dir%\\include > nul
copy %source_dir%\\include\\libs\\function\\taosudf.h %target_dir%\\include > nul
copy %binary_dir%\\build\\lib\\taos.lib %target_dir%\\driver > nul
copy %binary_dir%\\build\\bin\\taos.dll %target_dir%\\ > nul
copy %binary_dir%\\build\\bin\\taosnative.dll %target_dir%\\ > nul
copy %binary_dir%\\build\\bin\\pthreadVC3.dll %target_dir%\\ > nul
copy %binary_dir%\\build\\lib\\taosnative.lib %target_dir%\\driver > nul
copy %binary_dir%\\build\\lib\\taosnative_static.lib %target_dir%\\driver > nul
copy %binary_dir%\\build\\bin\\taos.exe %target_dir% > nul
if exist %binary_dir%\\build\\bin\\taosBenchmark.exe (
    copy %binary_dir%\\build\\bin\\taosBenchmark.exe %target_dir% > nul
)
if exist %binary_dir%\\build\\lib\\taosws.lib (
    copy %binary_dir%\\build\\lib\\taosws.lib %target_dir%\\driver  > nul
)
if exist %binary_dir%\\build\\bin\\taosws.dll (
    copy %binary_dir%\\build\\bin\\taosws.dll %target_dir%\\ > nul
    copy %binary_dir%\\build\\include\\taosws.h %target_dir%\\include > nul
)
if exist %binary_dir%\\build\\bin\\taospyudf.dll (
    copy %binary_dir%\\build\\bin\\taospyudf.dll %target_dir%\\ > nul
)
if exist %binary_dir%\\build\\bin\\taosdump.exe (
    copy %binary_dir%\\build\\bin\\taosdump.exe %target_dir% > nul
)
if /I "%Enterprise%"=="TRUE" (
    if exist %binary_dir%\\build\\bin\\taosx.exe (
        copy %binary_dir%\\build\\bin\\taosx.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\taos-explorer.exe (
        copy %binary_dir%\\build\\bin\\taos-explorer.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\tmq_sim.exe (
        copy %binary_dir%\\build\\bin\\tmq_sim.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\tsim.exe (
        copy %binary_dir%\\build\\bin\\tsim.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\tmq_taosx_ci.exe (
        copy %binary_dir%\\build\\bin\\tmq_taosx_ci.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\tmq_demo.exe (
        copy %binary_dir%\\build\\bin\\tmq_demo.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\dumper.exe (
        copy %binary_dir%\\build\\bin\\dumper.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\runUdf.exe (
        copy %binary_dir%\\build\\bin\\runUdf.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\create_table.exe (
        copy %binary_dir%\\build\\bin\\create_table.exe %target_dir% > nul
    )
    if exist %binary_dir%\\build\\bin\\*explorer.exe (
        copy %binary_dir%\\build\\bin\\*explorer.exe %target_dir% > nul
    )
)

copy %binary_dir%\\build\\bin\\taosd.exe %target_dir% > nul
call "%source_dir%\\packaging\\tools\\stage_mimalloc.bat" "%TD_MIMALLOC_BIN_DIR%" "%target_dir%" "%TD_MIMALLOC_NAME%"
if errorlevel 1 exit /b 1
copy %binary_dir%\\build\\bin\\taosudf.exe %target_dir% > nul
copy %binary_dir%\\build\\bin\\taosmqtt.exe %target_dir% > nul

rem // ── Federated-query dependency package ──────────────────────────────────
rem //   When INSTALL_FQ_RUNTIME_LIBS is ON the build stages the provider
rem //   client DLLs and the SQL Server ODBC driver MSI in build\bin.  Copy
rem //   them into the installation tree so the installer carries them.
if /I "%install_fq_runtime_libs%"=="ON" (
    if exist "%source_dir%\\packaging\\tools\\stage_fq_runtime.bat" (
        call "%source_dir%\\packaging\\tools\\stage_fq_runtime.bat" "%binary_dir%\\build\\bin" "%target_dir%" "%build_with_odbc%" "%build_with_odbc%"
        if errorlevel 1 (
            echo Failed to stage the federated-query runtime dependencies
            exit /b 1
        )
    ) else (
        echo Missing federated-query staging script: %source_dir%\\packaging\\tools\\stage_fq_runtime.bat
        exit /b 1
    )
    rem // Oracle Instant Client selection (install.sh parity): the fixed
    rem // server-family -> client mapping is applied to the staged tree.
    rem // TD_ORACLE_SERVER_VERSION is 11g/12c/18c/19c/21c/23ai/26ai/none;
    rem // TD_ORACLE_CLIENT optionally forces 19c/23ai where allowed.  An
    rem // empty selection keeps the package default (23ai when both trees
    rem // are present, otherwise the only staged generation).
    if exist "%target_dir%\\driver\\oracle\\active" (
        if exist "%source_dir%\\packaging\\tools\\stage_oracle_client.bat" (
            call "%source_dir%\\packaging\\tools\\stage_oracle_client.bat" "%target_dir%" "%TD_ORACLE_SERVER_VERSION%" "%TD_ORACLE_CLIENT%"
            if errorlevel 1 (
                echo Failed to select the Oracle Instant Client generation
                exit /b 1
            )
        ) else (
            echo Missing Oracle client selection script: %source_dir%\\packaging\\tools\\stage_oracle_client.bat
            exit /b 1
        )
    )
)
rem // ── Archive PDB files for crash-dump symbolication ──────────────────────
rem //   PDBs are NOT shipped to end-users.  They must be stored internally,
rem //   keyed by version number, so that field crash dumps can be analysed.
rem //   Layout:  <binary_dir>\symbols\<verNumber>\*.pdb
set pdb_archive=%binary_dir%\\symbols\\%verNumber%
if exist "%binary_dir%\\build\\bin\\*.pdb" (
    if not exist "%pdb_archive%" mkdir "%pdb_archive%"
    copy "%binary_dir%\\build\\bin\\*.pdb" "%pdb_archive%\\" > nul
    echo PDB files archived to: %pdb_archive%
)
rem // ─────────────────────────────────────────────────────────────────────────
if exist %binary_dir%\\build\\bin\\taosadapter.exe (
    copy %binary_dir%\\build\\bin\\taosadapter.exe %target_dir% > nul
)
if exist %binary_dir%\\build\\bin\\taoskeeper.exe (
    copy %binary_dir%\\build\\bin\\taoskeeper.exe %target_dir% > nul
)

rem The stability installer verifies the copied files and synchronizes System32.
if defined TD_STABILITY_INSTALL_DIR exit /b 0

mshta vbscript:createobject("shell.application").shellexecute("%~s0",":hasAdmin","","runas",1)(window.close)

echo.
echo Please manually remove C:\TDengine from your system PATH environment after you remove TDengine software
echo.
echo To start/stop TDengine with administrator privileges:  %ESC%[92msc start/stop taosd %ESC%[0m

if exist %binary_dir%\\build\\bin\\taosadapter.exe (
    echo To start/stop taosAdapter with administrator privileges: %ESC%[92msc start/stop taosadapter %ESC%[0m
)

if exist %binary_dir%\\build\\bin\\taoskeeper.exe (
    echo To start/stop taosKeeper with administrator privileges: %ESC%[92msc start/stop taoskeeper %ESC%[0m
)

goto :eof

:hasAdmin

call :stop_delete
call :check_svc taosd
call :check_svc taosadapter
call :check_svc taoskeeper

if exist c:\\windows\\sysnative (
    echo x86
    copy /y C:\\TDengine\\bin\\taos.dll %windir%\\sysnative > nul
    copy /y C:\\TDengine\\bin\\taosnative.dll %windir%\\sysnative > nul
    copy /y C:\\TDengine\\bin\\pthreadVC3.dll %windir%\\sysnative > nul
    if exist C:\\TDengine\\bin\\taosws.dll (
        copy /y C:\\TDengine\\bin\\taosws.dll %windir%\\sysnative > nul
    )
    if exist C:\\TDengine\\bin\\taospyudf.dll (
        copy /y C:\\TDengine\\bin\\taospyudf.dll %windir%\\sysnative > nul
    )
) else (
    echo x64
    copy /y C:\\TDengine\\bin\\taos.dll C:\\Windows\\System32 > nul
    copy /y C:\\TDengine\\bin\\taosnative.dll C:\\Windows\\System32 > nul
    copy /y C:\\TDengine\\bin\\pthreadVC3.dll C:\\Windows\\System32 > nul
    if exist C:\\TDengine\\bin\\taosws.dll (
        copy /y C:\\TDengine\\bin\\taosws.dll C:\\Windows\\System32 > nul
    )
    if exist C:\\TDengine\\bin\\taospyudf.dll (
        copy /y C:\\TDengine\\bin\\taospyudf.dll C:\\Windows\\System32 > nul
    )
)

rem // create services
sc create "taosd" binPath= "C:\\TDengine\\taosd.exe --win_service" start= DEMAND
sc create "taosadapter" binPath= "C:\\TDengine\\taosadapter.exe" start= DEMAND
sc create "taoskeeper" binPath= "C:\\TDengine\\taoskeeper.exe" start= DEMAND

set "env=HKLM\System\CurrentControlSet\Control\Session Manager\Environment"
for /f "tokens=2*" %%I in ('reg query "%env%" /v Path ^| findstr /i "\<Path\>"') do (

    call :append_if_not_exists %%J

    rem // apply change to the current process
    for %%a in ("%%J;C:\TDengine") do path %%~a
)

rem // use setx to set a temporary throwaway value to trigger a WM_SETTINGCHANGE
rem // applies change to new console windows without requiring a reboot
(setx /m foo bar & reg delete "%env%" /f /v foo) >NUL 2>NUL

goto :end

:append_if_not_exists
set "_origin_paths=%*"
set "_paths=%*"
set "_found=0"
:loop
for /f "tokens=1* delims=;" %%x in ("%_paths%") do (
    if "%%x" EQU "C:\TDengine" (
      set "_found=1"
    ) else (
      set "_paths=%%y"
      goto :loop
    )
)
if "%_found%" == "0" (
  rem // make addition persistent through reboots
  reg add "%env%" /f /v Path /t REG_EXPAND_SZ /d "%_origin_paths%;C:\TDengine"
)
exit /B 0

:stop_delete
sc stop taosd
sc delete taosd
sc stop taosadapter
sc delete taosadapter
sc stop taoskeeper
sc delete taoskeeper
exit /B 0

:check_svc
sc query %1 >nul 2>nul && goto :check_svc %1
exit /B 0

:end
