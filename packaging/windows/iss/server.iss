; Copyright (c) TAOS Data, Inc. All rights reserved.
;
; SPDX-License-Identifier: LicenseRef-TAOSData-Commercial
;
; This file is proprietary to TAOS Data, Inc. and may contain confidential
; information. No rights are granted by this file. Use is permitted only
; under a written agreement with TAOS Data, Inc. or an authorized affiliate.
; Unauthorized copying, modification, distribution, or disclosure, in whole
; or in part, by any medium, is strictly prohibited.

#define MyInstallerDir AddBackslash(ExtractFileDir((__PATHFILENAME__ == "") ? SourcePath + "\template.iss" : __PATHFILENAME__))
#define MyInternalPackagingDir (DirExists(MyInstallerDir + "..\..\..\..\taos-internal\packaging") ? MyInstallerDir + "..\..\..\..\taos-internal\packaging\" : MyInstallerDir + "..\..\..\..\enterprise\packaging\")

#define OPCGdbaInstallPath "c:\\Windows\SysWOW64"
#define MyAppName "TDengine"
#define MyOracleVersionedLayout 1
#define MyOracleFlatExcludes "fips*.dll,oci*.dll,oraons.dll,orannz*.dll,oraocci*.dll,oraociei*.dll,orasql*.dll,sqora*.dll,sqres*.dll,legacy.dll,extks.dll,pkcs11.dll"
#define MyAppPublisher "taosdata"
#define MyAppURL "http://www.taosdata.com/"
#define MyAppBeforeInstallTxt "windows_before_install.txt"
#define MyAppIco "favicon.ico"
#define MyAppInstallDir "C:\TDengine"
#define MyAppOutputDir "./"
#ifndef MyAppSourceDir
#define MyAppSourceDir "C:\TDengine"
#endif
#ifndef MyPackageRole
#define MyPackageRole "full"
#endif
;#define MyAppAllFile "\*"
#define MyAppCfgName "\cfg\*"
#define MyAppDriverName "\driver\*"
#define MyAppConnectorName "\connector\*"
#define MyAppExamplesName "\examples\*"
#define MyAppIncludeName "\include\*"
#define MyAppPluginsName "\plugins\*"
#define MyAppExeName "\*.exe"
#define MyAppTaskKillExeExcludes "taos.exe,taosBenchmark.exe,taosdump.exe,taosd.exe,taosadapter.exe,taoskeeper.exe,taosx.exe,xnoded.exe,taos-explorer.exe"
#define MyAppServiceStageDir "{tmp}\TDengine-service-new"
#define MyAppTaosExeName "\taos.bat"
#define MyAppTaosdemoExeName "\taosBenchmark.exe"
#define MyAppDLLName "\*.dll"
;#define MyAppVersion "3.0"
;#define MyAppInstallName "TDengine"
#define MyProductFullName "TDengine TSDB"
[Setup]
SourceDir={#MyInternalPackagingDir}windows
VersionInfoVersion={#MyAppVersion}
AppId={{A0F7A93C-79C4-485D-B2B8-F0D03DF42FAB}
AppName={#CusName}
AppVersion={#MyAppVersion}
;AppVerName={#MyAppName} {#MyAppVersion}
AppPublisher={#MyAppPublisher}
AppPublisherURL={#MyAppURL}
AppSupportURL={#MyAppURL}
AppUpdatesURL={#MyAppURL}
DefaultDirName={#MyAppInstallDir}
DefaultGroupName={#MyProductFullName}
DisableProgramGroupPage=yes
UsePreviousGroup=no
InfoBeforeFile={#MyAppBeforeInstallTxt}
OutputDir={#MyAppOutputDir}
OutputBaseFilename={#MyAppInstallName}
SetupIconFile={#MyAppIco}
UninstallDisplayIcon={app}\include\favicon.ico
WizardStyle=modern
Compression=lzma
CloseApplications=force
SolidCompression=yes
ChangesEnvironment=yes
DisableDirPage=no
UsePreviousAppDir=yes
Uninstallable=yes
ArchitecturesAllowed=x64
ArchitecturesInstallIn64BitMode=x64

[Languages]
Name: "chinesesimp"; MessagesFile: "compiler:Default.isl"
;Name: "english"; MessagesFile: "compiler:Languages\English.isl"

[Files]
#include "vc_redist_files.issinc"
#include "fq_runtime_files.issinc"
;Source: {#MyAppSourceDir}{#MyAppAllFile}; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: taos.bat; DestDir: "{app}\include"; Flags: igNoreversion;
;Source: taosdemo.png; DestDir: "{app}\include"; Flags: igNoreversion;
;Source: taosShell.png; DestDir: "{app}\include"; Flags: igNoreversion;
Source: favicon.ico; DestDir: "{app}\include"; Flags: igNoreversion;
Source: start-all.bat; DestDir: "{app}"; Flags: igNoreversion;
Source: reconcile-tsdb-nodes.ps1; DestDir: "{app}"; Flags: ignoreversion;
Source: stop-all.bat; DestDir: "{app}"; Flags: igNoreversion;
Source: README.txt; DestDir: "{app}"; Flags: igNoreversion;
Source: {#MyAppSourceDir}\taos.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taos.exe')
Source: {#MyAppSourceDir}\taosBenchmark.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taosBenchmark.exe')
Source: {#MyAppSourceDir}\taosdump.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taosdump.exe')
Source: {#MyAppSourceDir}\taosd.exe; DestDir: "{#MyAppServiceStageDir}"; DestName: "taosd.exe"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taosd.exe')
Source: {#MyAppSourceDir}\taosadapter.exe; DestDir: "{#MyAppServiceStageDir}"; DestName: "taosadapter.exe"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taosadapter.exe')
Source: {#MyAppSourceDir}\taoskeeper.exe; DestDir: "{#MyAppServiceStageDir}"; DestName: "taoskeeper.exe"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taoskeeper.exe')
Source: {#MyAppSourceDir}\taosx.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taosx.exe')
Source: {#MyAppSourceDir}\xnoded.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('xnoded.exe')
Source: {#MyAppSourceDir}\taos-explorer.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('taos-explorer.exe')
Source: {#MyAppSourceDir}{#MyAppDLLName}; DestDir: "{win}\System32"; Excludes: "mimalloc*.dll,caching_sha2_password.dll,sha256_password.dll,client_ed25519.dll,dialog.dll,mysql_clear_password.dll,pvio_shmem.dll,libmariadb*.dll,libmysqlclient*.dll,libpq*.dll,libssl*.dll,libcrypto*.dll,libintl*.dll,libiconv*.dll,libwinpthread*.dll,taos_ext_influx_arrow*.dll,fips*.dll,oci*.dll,oraons.dll,orannz*.dll,oraocci*.dll,oraociei*.dll,orasql*.dll,sqora*.dll,sqres*.dll,legacy.dll,extks.dll,pkcs11.dll"; Flags: igNoreversion 64bit;Check:IsWin64;
Source: {#MyAppSourceDir}\mimalloc-LICENSE.txt; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\set_taos_malloc.ps1; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\append\opc_gdba_32\*; DestDir: "{#OPCGdbaInstallPath}\"; Flags: uninsneveruninstall onlyifdoesntexist skipifsourcedoesntexist; Check: ShouldInstallOPC
Source: {#MyAppSourceDir}{#MyAppCfgName}; DestDir: "{app}\cfg"; Excludes: "snode_flag,xnode_flag"; Flags: igNoreversion recursesubdirs createallsubdirs onlyifdoesntexist uninsneveruninstall
Source: {#MyAppSourceDir}{#MyAppDriverName}; DestDir: "{app}\driver"; Excludes: "oracle\active"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\driver\oracle\active; DestDir: "{app}\driver\oracle"; Flags: ignoreversion skipifsourcedoesntexist; Check: ShouldInstallOracleDefault
Source: {#MyAppSourceDir}{#MyAppDLLName}; DestDir: "{app}\driver"; Excludes: "{#MyOracleFlatExcludes}"; Flags: igNoreversion
#if MyPackageRole != "core"
Source: {#MyAppSourceDir}{#MyAppConnectorName}; DestDir: "{app}\connector"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppExamplesName}; DestDir: "{app}\examples"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\plugins\*; DestDir: "{app}\plugins"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\share\tsdb-docs\*; DestDir: "{app}\share\tsdb-docs"; Flags: ignoreversion recursesubdirs createallsubdirs skipifsourcedoesntexist
#endif
Source: {#MyAppSourceDir}\.package-info.ini; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\.extension-files.txt; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist uninsneveruninstall
Source: {#MyAppSourceDir}{#MyAppIncludeName}; DestDir: "{app}\include"; Excludes: "taos.bat"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\taos_odbc\*; DestDir: "{app}\taos_odbc"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\taosx-srv.exe; DestDir: "{#MyAppServiceStageDir}"; DestName: "taosx-srv.exe"; Flags: igNoreversion recursesubdirs createallsubdirs skipifsourcedoesntexist; BeforeInstall: TaskKill('taosx-srv.exe')
Source: {#MyAppSourceDir}\taos-explorer-srv.exe; DestDir: "{#MyAppServiceStageDir}"; DestName: "taos-explorer-srv.exe"; Flags: igNoreversion recursesubdirs createallsubdirs skipifsourcedoesntexist; BeforeInstall: TaskKill('taos-explorer-srv.exe')
Source: "{#MyAppServiceStageDir}\taosd.exe"; DestDir: "{app}"; Flags: external ignoreversion; BeforeInstall: TaskKill('taosd.exe')
Source: "{#MyAppServiceStageDir}\taosadapter.exe"; DestDir: "{app}"; Flags: external ignoreversion; BeforeInstall: TaskKill('taosadapter.exe')
Source: "{#MyAppServiceStageDir}\taoskeeper.exe"; DestDir: "{app}"; Flags: external ignoreversion; BeforeInstall: TaskKill('taoskeeper.exe')
Source: "{#MyAppServiceStageDir}\taosx-srv.exe"; DestDir: "{app}"; Flags: external ignoreversion skipifsourcedoesntexist; BeforeInstall: TaskKill('taosx-srv.exe')
Source: "{#MyAppServiceStageDir}\taos-explorer-srv.exe"; DestDir: "{app}"; Flags: external ignoreversion skipifsourcedoesntexist; BeforeInstall: TaskKill('taos-explorer-srv.exe')
Source: {#MyAppSourceDir}{#MyAppExeName}; DestDir: "{app}"; Excludes: "odbc_install.exe,{#MyAppExcludeSource},{#MyAppTaskKillExeExcludes},taosx-srv.exe,taosx-agent-srv.exe,taos-explorer-srv.exe"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\*.dll; DestDir: "{app}"; Excludes: "{#MyOracleFlatExcludes}"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\*.xml; DestDir: "{app}"; Excludes: "taosx-agent-srv.xml"; Flags: igNoreversion recursesubdirs createallsubdirs


[INI]
; Written by core/full, never by the extension: this installed uninstaller
; understands Oracle root resources and versioned registration cleanup (including same-version rebuilds).
Filename: "{app}\.package-info.ini"; Section: "package"; Key: "extension_resource_version"; String: "3"

[Dirs]
Name: "{app}\cfg"; Flags: uninsneveruninstall
Name: "{app}\log"; Flags: uninsneveruninstall

[Components]
Name: "component"; Description: "OPC DLL (OPC Data Access Automation Interface) - http://www.gray-box.net/daawrapper.php?lang=en";

[run]
Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " ""{#OPCGdbaInstallPath}\gbda_aut.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC
Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " ""{#OPCGdbaInstallPath}\gbhda_aw.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC

[Registry]
Root: HKLM; Subkey: "SYSTEM\CurrentControlSet\Control\Session Manager\Environment"; \
    ValueType: expandsz; ValueName: "Path"; ValueData: "{olddata};{app}"; \
    Check: NeedsAddPath(ExpandConstant('{app}'))

[Code]
#include "vc_redist_code.issinc"
#include "fq_runtime_code.issinc"
function ExtensionFileAttributes(FileName: String): LongWord;
  external 'GetFileAttributesW@kernel32.dll stdcall';

function IsExtensionPathSafe(BaseDir, FileName: String): Boolean;
var
  Current: String;
  Attributes: LongWord;
begin
  Result := False;
  Current := FileName;
  while Length(Current) >= Length(BaseDir) do
  begin
    Attributes := ExtensionFileAttributes(Current);
    if (Attributes <> $FFFFFFFF) and ((Attributes and $400) <> 0) then exit;
    if CompareText(Current, BaseDir) = 0 then break;
    Current := ExtractFileDir(Current);
  end;
  Result := True;
end;

function IsOracleExtensionResource(Name: String): Boolean;
begin
  { Keep aligned with OracleRootResources in install-extension.ps1. }
  Result := (Name = 'fips.dll') or (Name = 'fips1403.dll')
    or (Name = 'oraons.dll') or (Name = 'oci.dll') or (Name = 'ociw32.dll') or (Name = 'orannz.dll')
    or (Name = 'oraocci23.dll') or (Name = 'oraocci23d.dll')
    or (Name = 'oraociei.dll') or (Name = 'orasql.dll')
    or (Name = 'sqora32.dll') or (Name = 'sqoras32.dll')
    or (Name = 'sqresja.dll') or (Name = 'sqresus.dll')
    or (Name = 'odbc_install.exe') or (Name = 'oraociei19.dll')
    or (Name = 'oraociei23.dll') or (Name = 'orannzsbb19.dll') or (Name = 'orannz19.dll') or (Name = 'orannz23.dll')
    or (Name = 'oraocci19.dll') or (Name = 'oraocci19d.dll')
    or (Name = 'orasql19.dll') or (Name = 'orasql23.dll');
end;

{ Remove only byte-identical Oracle copies owned by this installation.
  A different file is preserved for manual review; never touch System32. }
procedure RemoveLegacyOracleCopies;
var
  Names: TFindRec;
  I, J: Integer;
  Roots: array[0..2] of String;
  Clients: array[0..1] of String;
  OldPath, SourcePath, BaseDir: String;
begin
  BaseDir := ExpandConstant('{app}');
  Roots[0] := BaseDir;
  Roots[1] := BaseDir + '\driver';
  Roots[2] := BaseDir + '\driver\oracle';
  Clients[0] := Roots[2] + '\19c';
  Clients[1] := Roots[2] + '\23ai';
  for I := 0 to 2 do
    if FindFirst(Roots[I] + '\*', Names) then
    begin
      try
        repeat
          if IsOracleExtensionResource(Lowercase(Names.Name)) then
          begin
            OldPath := Roots[I] + '\' + Names.Name;
            for J := 0 to 1 do
            begin
              SourcePath := Clients[J] + '\' + Names.Name;
              if FileExists(SourcePath) and IsExtensionPathSafe(BaseDir, OldPath)
                and IsExtensionPathSafe(BaseDir, SourcePath) then
                if GetSHA256OfFile(OldPath) = GetSHA256OfFile(SourcePath) then
                begin
                  if not DeleteFile(OldPath) then
                    RaiseException('Could not remove legacy Oracle copy: ' + OldPath);
                  break;
                end;
            end;
          end;
        until not FindNext(Names);
      finally
        FindClose(Names);
      end;
    end;
end;

function IsFQExtensionDll(Name: String): Boolean;
begin
  if Pos('driver/', Name) = 1 then Delete(Name, 1, 7);
  Result := (Pos('/', Name) = 0) and (ExtractFileExt(Name) = '.dll')
    and ((Name = 'caching_sha2_password.dll') or (Name = 'sha256_password.dll')
      or (Name = 'client_ed25519.dll') or (Name = 'dialog.dll')
      or (Name = 'mysql_clear_password.dll') or (Name = 'pvio_shmem.dll')
      or (Pos('libmariadb', Name) = 1) or (Pos('libmysqlclient', Name) = 1)
      or (Pos('libpq', Name) = 1) or (Pos('libssl', Name) = 1)
      or (Pos('libcrypto', Name) = 1) or (Pos('libintl', Name) = 1)
      or (Pos('libiconv', Name) = 1) or (Pos('libwinpthread', Name) = 1)
      or (Pos('taos_ext_influx_arrow', Name) = 1));
end;

function IsExtensionResource(Relative: String): Boolean;
var
  Lower: String;
begin
  Lower := Lowercase(Relative);
  Result := (Pos('..', Lower) = 0) and (Pos(':', Lower) = 0)
    and (Pos('\', Lower) = 0) and (Pos('*', Lower) = 0)
    and (Pos('?', Lower) = 0)
    and ((Pos('plugins/', Lower) = 1) or (Pos('connector/', Lower) = 1)
      or (Pos('examples/', Lower) = 1) or (Pos('share/tsdb-docs/', Lower) = 1)
      or (Pos('driver/oracle/', Lower) = 1) or (Lower = 'driver/msodbcsql18.msi')
      or IsFQExtensionDll(Lower) or IsOracleExtensionResource(Lower));
end;

function RemoveExtensionResources(BaseDir: String): Boolean;
var
  Lines: TArrayOfString;
  I: Integer;
  FileName, Relative, Target, ParentDir: String;
begin
  Result := True;
  FileName := AddBackslash(BaseDir) + '.extension-files.txt';
  if not FileExists(FileName) then exit;
  if not LoadStringsFromFile(FileName, Lines) then
  begin
    Result := False;
    exit;
  end;
  for I := 0 to GetArrayLength(Lines) - 1 do
  begin
    Relative := Trim(Lines[I]);
    if Relative = '' then continue;
    if not IsExtensionResource(Relative) then
    begin
      Log('Invalid extension resource path: ' + Relative);
      Result := False;
      continue;
    end;
    StringChangeEx(Relative, '/', '\', True);
    Target := AddBackslash(BaseDir) + Relative;
    if not IsExtensionPathSafe(BaseDir, Target) then
    begin
      Log('Refusing to remove extension resource through a reparse point: ' + Target);
      Result := False;
      continue;
    end;
    if FileExists(Target) then
      if not DeleteFile(Target) then Result := False;
    ParentDir := ExtractFileDir(Target);
    while (Length(ParentDir) > Length(BaseDir)) do
    begin
      if not RemoveDir(ParentDir) then break;
      ParentDir := ExtractFileDir(ParentDir);
    end;
  end;
  if Result then DeleteFile(FileName);
end;

{ Legacy full packages predate the ownership list. Check every entry before
  removing their optional resource directories; never follow a reparse point. }
function IsLegacyExtensionTreeSafe(BaseDir, DirName: String): Boolean;
var
  FindRec: TFindRec;
  Child: String;
begin
  Result := IsExtensionPathSafe(BaseDir, DirName);
  if not Result or not DirExists(DirName) then exit;
  if FindFirst(AddBackslash(DirName) + '*', FindRec) then
  begin
    try
      repeat
        if (FindRec.Name <> '.') and (FindRec.Name <> '..') then
        begin
          Child := AddBackslash(DirName) + FindRec.Name;
          if (FindRec.Attributes and $400) <> 0 then
            Result := False
          else if (FindRec.Attributes and $10) <> 0 then
            Result := IsLegacyExtensionTreeSafe(BaseDir, Child);
          if not Result then exit;
        end;
      until not FindNext(FindRec);
    finally
      FindClose(FindRec);
    end;
  end;
end;

function RemoveLegacyExtensionResources(BaseDir: String): Boolean;
var
  Roots: TArrayOfString;
  I: Integer;
  DirName: String;
begin
  Result := False;
  SetArrayLength(Roots, 4);
  Roots[0] := 'plugins';
  Roots[1] := 'connector';
  Roots[2] := 'examples';
  Roots[3] := 'share\tsdb-docs';
  for I := 0 to GetArrayLength(Roots) - 1 do
    if not IsLegacyExtensionTreeSafe(BaseDir, AddBackslash(BaseDir) + Roots[I]) then exit;
  for I := 0 to GetArrayLength(Roots) - 1 do
  begin
    DirName := AddBackslash(BaseDir) + Roots[I];
    if DirExists(DirName) then
      if not DelTree(DirName, True, True, True) then exit;
  end;
  Result := True;
end;

function LoadTextFilePreserveCompat(FileName: string; var Lines: TArrayOfString): Boolean;
begin
  Result := LoadStringsFromFile(FileName, Lines);
end;

function SaveStringsToUTF8FileWithoutBOM(FileName: String; const Lines: TArrayOfString): Boolean;
var
  Content: AnsiString;
begin
  Result := SaveStringsToUTF8File(FileName, Lines, False);
  if not Result then
    exit;
  Result := LoadStringFromFile(FileName, Content);
  if not Result then
    exit;
  if (Length(Content) >= 3) and (Ord(Content[1]) = $EF)
    and (Ord(Content[2]) = $BB) and (Ord(Content[3]) = $BF) then
    Delete(Content, 1, 3);
  Result := SaveStringToFile(FileName, Content, False);
end;

procedure AddMonitorFqdnIfNotExists;
var
  FqdnLine, CfgFile, LineStr: string;
  Lines: TArrayOfString;
  I: Integer;
  Found: Boolean;
begin
  CfgFile := ExpandConstant('{app}\cfg\taos.cfg');
  FqdnLine := 'monitorFqdn ' + GetComputerNameString();
  Found := False;
  SetArrayLength(Lines, 0);

  if not FileExists(CfgFile) then
    exit;
  if not LoadTextFilePreserveCompat(CfgFile, Lines) then
    exit;


  for I := 0 to GetArrayLength(Lines) - 1 do
  begin
    LineStr := Trim(Lines[I]);
    // Skip comment lines
    if (LineStr = '') or (Copy(LineStr, 1, 1) = '#') then
      continue;
    // Ignore leading whitespace and comments, check if line starts with monitorFqdn
    if Pos('monitorFqdn ', LineStr) = 1 then
    begin
      Found := True;
      Break;
    end;
  end;

  if not Found then
  begin
    // Ensure the new line is independent
    if (GetArrayLength(Lines) > 0) and (Trim(Lines[GetArrayLength(Lines)-1]) <> '') then
      begin
        SetArrayLength(Lines, GetArrayLength(Lines) + 1);
        Lines[GetArrayLength(Lines) - 1] := '';
      end;

    SetArrayLength(Lines, GetArrayLength(Lines) + 1);
    Lines[GetArrayLength(Lines) - 1] := FqdnLine;
    SaveStringsToUTF8FileWithoutBOM(CfgFile, Lines);
  end;
end;

function NeedsAddPath(Param: string): boolean;
var
  OrigPath: string;
begin
  if not RegQueryStringValue(HKEY_LOCAL_MACHINE,
    'SYSTEM\CurrentControlSet\Control\Session Manager\Environment',
    'Path', OrigPath)
  then begin
    Result := True;
    exit;
  end;
  { look for the path with leading and trailing semicolon }
  { Pos() returns 0 if not found }
  Result := Pos(';' + Param + ';', ';' + OrigPath + ';') = 0;
end;

function RemovePath(Param: string): Boolean;
var
  OrigPath: string;
  NewPath: string;
begin
  Result := True;
  if not RegQueryStringValue(HKEY_LOCAL_MACHINE,
    'SYSTEM\CurrentControlSet\Control\Session Manager\Environment',
    'Path', OrigPath)
  then begin
    exit;
  end;

  NewPath := ';' + OrigPath + ';';
  while StringChangeEx(NewPath, ';' + Param + ';', ';', True) > 0 do
  begin
  end;
  while StringChangeEx(NewPath, ';;', ';', True) > 0 do
  begin
  end;

  if (Length(NewPath) > 0) and (Copy(NewPath, 1, 1) = ';') then
    Delete(NewPath, 1, 1);
  if (Length(NewPath) > 0) and (Copy(NewPath, Length(NewPath), 1) = ';') then
    Delete(NewPath, Length(NewPath), 1);

  if NewPath <> OrigPath then
    Result := RegWriteExpandStringValue(HKEY_LOCAL_MACHINE,
      'SYSTEM\CurrentControlSet\Control\Session Manager\Environment',
      'Path', NewPath);
end;

var
  InstallPath: String;
  ConfigureInstallPaths: Boolean;
  ExistingInstallDir: String;
  ServiceRegistrationFailed: Boolean;
  ServiceInstallCompleted: Boolean;
  ServiceFilesInstalling: Boolean;
  ServiceFilesTouched: TArrayOfString;

procedure TaskKill(FileName: String); forward;
procedure AlignInstallContentToCaption; forward;
function BackupServiceBinaries: String; forward;

function GetExistingInstallDir: String;
var
  AppPath: String;
begin
  Result := '';
  if RegQueryStringValue(HKEY_LOCAL_MACHINE, 'SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall\{A0F7A93C-79C4-485D-B2B8-F0D03DF42FAB}_is1', 'Inno Setup: App Path', AppPath) and DirExists(AppPath) then
    Result := RemoveBackslashUnlessRoot(AppPath);
end;

function NormalizeInstallDir(InstallDir: string): string;
begin
  InstallDir := RemoveBackslashUnlessRoot(InstallDir);
  if CompareText(ExtractFileName(InstallDir), 'TDengine') = 0 then
    Result := InstallDir
  else
    Result := AddBackslash(InstallDir) + 'TDengine';
end;

procedure NormalizeInstallDirectory;
begin
  if WizardForm.DirEdit.Text <> '' then
    WizardForm.DirEdit.Text := NormalizeInstallDir(WizardForm.DirEdit.Text);
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  Result := EnsureFQRuntime(NeedsRestart);
  if Result <> '' then exit;
  NormalizeInstallDirectory;
  if (ExistingInstallDir <> '') and (CompareText(WizardDirValue(), ExistingInstallDir) <> 0) then
  begin
    Result := 'An existing TDengine TSDB installation was found at ' + ExistingInstallDir + '.' + #13#10 + #13#10 + 'To prevent service and configuration conflicts, this upgrade must use the existing installation directory.';
    exit;
  end;
  if ExistingInstallDir <> '' then WizardForm.DirEdit.Text := ExistingInstallDir;
  InstallPath := WizardDirValue();
  ConfigureInstallPaths := not FileExists(InstallPath + '\cfg\taos.cfg');

  { Stop the complete previous installation before Setup starts replacing files.
    Per-file BeforeInstall calls remain as a last line of defence, but doing this
    up front prevents a service process from holding its executable mid-copy. }
  TaskKill('taoskeeper.exe');
  TaskKill('taos-explorer-srv.exe');
  TaskKill('taosx-srv.exe');
  TaskKill('taosadapter.exe');
  TaskKill('taosd.exe');
  TaskKill('xnoded.exe');
  { Preserve optional resources unless the caller explicitly requests the
    previous cleanup policy. Explicit uninstall still removes owned files. }
  if ExpandConstant('{param:CLEANINSTALL|0}') = '1' then
  begin
#if MyPackageRole == "core"
  if (ExistingInstallDir <> '') and not FileExists(InstallPath + '\.extension-files.txt') then
    if not RemoveLegacyExtensionResources(InstallPath) then
    begin
      Result := 'Cannot remove legacy extension resources. Close applications using plugins and remove directory junctions before retrying.';
      exit;
    end;
#endif
  if not RemoveExtensionResources(InstallPath) then
  begin
    Result := 'Cannot replace installed extension resources. Close applications using TDengine plugins and retry.';
    exit;
  end;
  end;
  Result := BackupServiceBinaries;
end;

{ Checks whether ProcessName is running via tasklist.
  Returns True if the process appears to be running.
  Sets CheckOk to True only when the tasklist command ran successfully
  and we could reliably parse the output; False means the result is
  just a conservative guess (assume still running). }
function GetServiceName(ProcessName: String): String;
begin
  Result := '';
  if ProcessName = 'taosd.exe' then
    Result := 'taosd'
  else if ProcessName = 'taosadapter.exe' then
    Result := 'taosadapter'
  else if ProcessName = 'taoskeeper.exe' then
    Result := 'taoskeeper'
  else if ProcessName = 'taosx-srv.exe' then
    Result := 'taosx'
  else if ProcessName = 'taos-explorer-srv.exe' then
    Result := 'taos-explorer';
end;

function IsProcessRunning(ProcessName: String; var CheckOk: Boolean): Boolean;
var
  ResultCode: Integer;
  OutputFile: String;
  OutputText: AnsiString;
begin
  Result := True;
  CheckOk := False;
  OutputFile := ExpandConstant('{tmp}\tasklist_' + ProcessName + '.txt');
  DeleteFile(OutputFile);
  if not Exec(ExpandConstant('{cmd}'), '/c ""' + ExpandConstant('{sys}\tasklist.exe') + '" /FI "IMAGENAME eq ' + ProcessName + '" /NH > "' + OutputFile + '""', '', SW_HIDE, ewWaitUntilTerminated, ResultCode) then
    exit;
  if ResultCode <> 0 then
    exit;
  if not LoadStringFromFile(OutputFile, OutputText) then
    exit;
  CheckOk := True;
  Result := Pos(UpperCase(ProcessName), UpperCase(OutputText)) > 0;
end;


procedure TaskKill(FileName: String);
var
  ResultCode: Integer;
  ServiceName: String;
  I: Integer;
  CheckFailCount: Integer;
  CheckOk: Boolean;
  IsServiceProc: Boolean;
begin
  ServiceName := GetServiceName(FileName);
  IsServiceProc := ServiceName <> '';

  if IsServiceProc then
  begin
    Exec(ExpandConstant('{sys}\sc.exe'), ' stop ' + ServiceName, '', SW_HIDE, ewWaitUntilTerminated, ResultCode);

    CheckFailCount := 0;
    for I := 1 to 60 do
    begin
      if not IsProcessRunning(FileName, CheckOk) then
        break;

      if CheckOk then
        CheckFailCount := 0
      else
      begin
        CheckFailCount := CheckFailCount + 1;
        if CheckFailCount >= 3 then
        begin
          Log('tasklist check failed 3 times in a row for ' + FileName + ', falling back to taskkill');
          break;
        end;
      end;

      Exec(ExpandConstant('{sys}\sc.exe'), ' stop ' + ServiceName, '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
      Sleep(500);
    end;
  end;

  if IsProcessRunning(FileName, CheckOk) then
    Exec(ExpandConstant('{sys}\taskkill.exe'), '/f /t /im ' + '"' + FileName + '"', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);

  for I := 1 to 20 do
  begin
    if not IsProcessRunning(FileName, CheckOk) then
      break;
    Sleep(250);
  end;
  Sleep(500);
end;


function IsVC2015x64Installed(): Boolean;
var
  InstallKey: String;
begin
  // Check for any VC++ 2015-2022 Redistributable (14.x versions)
  InstallKey := 'SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\x64';
  Result := RegKeyExists(HKEY_LOCAL_MACHINE, InstallKey);

  if not Result then
  begin
    InstallKey := 'SOFTWARE\WOW6432Node\Microsoft\VisualStudio\14.0\VC\Runtimes\x64';
    Result := RegKeyExists(HKEY_LOCAL_MACHINE, InstallKey);
  end;

  if Result then
    Log('find VC++ Redistributable x64,version 14.0+')
  else
    Log('find VC++ Redistributable x64，need to install version 14.0');
end;

function InitializeSetup(): Boolean;
begin
  Result := EnsureVCRuntime();
end;

var
  InputQueryPage: TInputQueryWizardPage;
  OutputMsgCheckPISDK: TOutputMsgMemoWizardPage;
  PISDKVersionString: string;
  OPCInstallFileFlag: Boolean;
  ExplorerAddInput: string;
  CustomFinishedLabel: TLabel;
  CustomFinishedLabel1: TLabel;
  CustomFinishedLabel2: TLabel;
  CustomFinishedLabel3: TLabel;
  SilentMode: Boolean;
  DeleteAllData: Boolean;

function ReplaceLineInFile(FileName, SearchText, ReplaceText: String): Boolean;
var
  Lines: TArrayOfString;
  I, PosSearch, CommentSearch, FqdnSearch: Integer;
  Found: Boolean;
begin
  Result := False;
  if LoadTextFilePreserveCompat(FileName, Lines) then
  begin
    Found := False;
    for I := 0 to GetArrayLength(Lines) - 1 do
    begin
      PosSearch := Pos(SearchText, Lines[I]);
      if PosSearch > 0 then
      begin
        Delete(Lines[I], PosSearch, Length(SearchText));
        Insert(ReplaceText, Lines[I], PosSearch);

        CommentSearch := Pos('#', Lines[I]);
        FqdnSearch := Pos('fqdn', Lines[I]);
        if CommentSearch > 0 then
          if FqdnSearch > 0 then
            begin
              Delete(Lines[I], CommentSearch, 1);
            end;
        Found := True;
      end;
    end;

    if Found then
    begin
      Result := SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
    end;
  end;
end;

function NextButtonClick(CurPageID: Integer): Boolean;
begin
  //if CurPageID = InputDirWizardPage.ID then begin
  //    WizardForm.DirEdit.Text := InputDirWizardPage.Values[0] + '/{#SubDirectory}';
  //    WizardForm.DirEdit.Update;
  //end;
  if CurPageID = wpSelectDir then
    NormalizeInstallDirectory;
  if CurPageID = InputQueryPage.ID then
  begin
    ExplorerAddInput := InputQueryPage.Values[0];
    begin
      ReplaceLineInFile(ExpandConstant('{app}\cfg\') + 'explorer.toml', 'localhost', ExplorerAddInput);
      ReplaceLineInFile(ExpandConstant('{app}\cfg\') + 'taosx.toml', 'localhost', ExplorerAddInput);
    end;
  end;
  Result := True;
end;

procedure MyBeforeInstall(filename: string);
var
  SourceFile: string;
  DestFile: string;
  NewDestFile: string;
begin
  SourceFile := '{#MyAppSourceDir}\cfg\' + filename;
  DestFile := ExpandConstant('{app}\cfg') + '\' + filename;
  if FileExists(SourceFile) then
    if FileExists(DestFile) then
      begin
        NewDestFile := ExpandConstant('{app}\cfg') + '\' + filename + '.new';
        if not FileCopy(SourceFile, NewDestFile, False) then
        begin
          MsgBox('Setup could not save the updated configuration file.', mbError, MB_OK);
        end;
      end;
end;

function ContainsSubstringIgnoreCase(const str, substr: string): Boolean;
  begin
    Result := Pos(AnsiLowerCase(substr), AnsiLowerCase(str)) > 0;
  end;

function GetPISDKVersionDesc() : string;
var
  ResultCode: Integer;
  OutputFile: string;
  OutputText: AnsiString;
  FileContent: TArrayOfString;
  PIPluginDir: string;
  PIProbeExe: string;
begin
  Log('InitializeSetup called');
  OutputFile := ExpandConstant('{tmp}\pisdk_version.txt');
  PIPluginDir := AddBackslash(WizardDirValue()) + 'plugins\pi';
  PIProbeExe := PIPluginDir + '\taosx-pi.exe';

  if not FileExists(PIProbeExe) then
  begin
    Log('PI SDK probe executable not available yet: ' + PIProbeExe);
    PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK check unavailable before installation.';
  end
  else if not ExecAsOriginalUser('cmd.exe', '/c taosx-pi.exe -pv >> "'+ OutputFile + '" 2>&1', PIPluginDir, SW_HIDE, ewWaitUntilTerminated, ResultCode) then
  begin
    PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK not found.';
  end
  else
  begin
    SetArrayLength(FileContent, 0);
    if not LoadStringsFromFile(OutputFile, FileContent) then
    begin
      Log('Unable to read PI SDK check output file: ' + OutputFile);
      PISDKVersionString := 'WARNING' + #13#10 + 'Unable to read PI SDK check output.';
    end
    else if GetArrayLength(FileContent) = 0 then
    begin
      Log('PI SDK check produced no output: ' + OutputFile);
      PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK check returned no output.';
    end
    else
    begin
      OutputText := FileContent[0];
      if ContainsSubstringIgnoreCase(OutputText, 'not found') then  begin
        PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK not found.';
      end
      else begin
        PISDKVersionString := OutputText + #13#10 + 'PI SDK Found' + #13#10 + 'OK';
      end;
    end
  end;
  Result := PISDKVersionString;
end;

procedure ExtendFinishedPageControl(Control: TControl);
begin
  Control.Left := Control.Left - WizardForm.WizardBitmapImage2.Width;
  Control.Width := Control.Width + WizardForm.WizardBitmapImage2.Width;
end;

function ReplaceXmlElementValue(FileName, ElementName, Value: String): Boolean;
var
  Lines: TArrayOfString;
  I, StartPos, EndPos: Integer;
  StartTag, EndTag: String;
  Found: Boolean;
begin
  Result := False;
  StringChangeEx(Value, '&', '&amp;', True);
  StringChangeEx(Value, '<', '&lt;', True);
  StringChangeEx(Value, '>', '&gt;', True);
  StartTag := '<' + ElementName + '>';
  EndTag := '</' + ElementName + '>';
  if LoadTextFilePreserveCompat(FileName, Lines) then
  begin
    Found := False;
    for I := 0 to GetArrayLength(Lines) - 1 do
    begin
      StartPos := Pos(StartTag, Lines[I]);
      EndPos := Pos(EndTag, Lines[I]);
      if (StartPos > 0) and (EndPos > StartPos) then
      begin
        Lines[I] := Copy(Lines[I], 1, StartPos + Length(StartTag) - 1) + Value
          + Copy(Lines[I], EndPos, Length(Lines[I]) - EndPos + 1);
        Found := True;
      end;
    end;
    if Found then
      Result := SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
  end;
end;

procedure InsertConfigLine(var Lines: TArrayOfString; Index: Integer; const Value: String);
var
  I, Count: Integer;
begin
  Count := GetArrayLength(Lines);
  SetArrayLength(Lines, Count + 1);
  for I := Count downto Index + 1 do
    Lines[I] := Lines[I - 1];
  Lines[Index] := Value;
end;

function TomlKeyMatches(const Line, Key: String): Boolean;
var
  Normalized: String;
begin
  Normalized := Trim(Line);
  if Copy(Normalized, 1, 1) = '#' then
    Normalized := Trim(Copy(Normalized, 2, Length(Normalized)));
  Result := Pos(Key + ' ', Normalized) = 1;
end;

function EscapeTomlBasicString(Value: String): String;
begin
  Result := Value;
  StringChangeEx(Result, '\', '\\', True);
  StringChangeEx(Result, '"', '\"', True);
end;

procedure SetTomlPath(FileName, Section, Key, Value: String);
var
  Lines: TArrayOfString;
  I, InsertAt: Integer;
  InSection, Found, IsSectionHeader: Boolean;
  Line, EscapedValue: String;
begin
  if not LoadTextFilePreserveCompat(FileName, Lines) then
    exit;

  EscapedValue := EscapeTomlBasicString(Value);
  InSection := Section = '';
  Found := False;
  InsertAt := GetArrayLength(Lines);
  for I := 0 to GetArrayLength(Lines) - 1 do
  begin
    Line := Trim(Lines[I]);
    IsSectionHeader := (Length(Line) >= 3) and (Copy(Line, 1, 1) = '[')
      and (Copy(Line, Length(Line), 1) = ']');
    if IsSectionHeader then
    begin
      if (Section = '') and InSection then
      begin
        InsertAt := I;
        InSection := False;
      end
      else if Line = '[' + Section + ']' then
      begin
        InSection := True;
        InsertAt := I + 1;
      end
      else if InSection then
        InSection := False;
      continue;
    end;

    if InSection and TomlKeyMatches(Line, Key) then
    begin
      Lines[I] := Key + ' = "' + EscapedValue + '"';
      Found := True;
      break;
    end;
  end;

  if not Found then
  begin
    if (Section <> '') and (InsertAt = GetArrayLength(Lines)) then
      exit;
    InsertConfigLine(Lines, InsertAt, Key + ' = "' + EscapedValue + '"');
  end;
  SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
end;

procedure SetTaosConfigPath(FileName, Key, Value: String);
var
  Lines: TArrayOfString;
  I: Integer;
  Found: Boolean;
begin
  if not LoadTextFilePreserveCompat(FileName, Lines) then
    exit;

  Found := False;
  for I := 0 to GetArrayLength(Lines) - 1 do
    if TomlKeyMatches(Lines[I], Key) then
    begin
      Lines[I] := Key + ' @' + Value + '@';
      Found := True;
      break;
    end;
  if not Found then
    InsertConfigLine(Lines, GetArrayLength(Lines), Key + ' @' + Value + '@');
  SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
end;

{ Resolve the fallback plugin directory against the actual installation, including
  upgrades from configurations that did not specify plugins_home. Explicit user
  settings remain unchanged. }
procedure ConfigurePluginDirectory;
var
  FileName, Line, Key: String;
  Lines: TArrayOfString;
  I, EqualsAt: Integer;
begin
  FileName := ExpandConstant('{app}\cfg\taosx.toml');
  if not LoadTextFilePreserveCompat(FileName, Lines) then
    exit;
  for I := 0 to GetArrayLength(Lines) - 1 do
  begin
    Line := Trim(Lines[I]);
    if Copy(Line, 1, 1) = '[' then break;
    if (Line = '') or (Copy(Line, 1, 1) = '#') then continue;
    EqualsAt := Pos('=', Line);
    if EqualsAt > 0 then
    begin
      Key := Trim(Copy(Line, 1, EqualsAt - 1));
      if (Key = 'plugins_home') or (Key = '"plugins_home"')
        or (Key = #39 + 'plugins_home' + #39) then exit;
    end;
  end;
  SetTomlPath(FileName, '', 'plugins_home', ExpandConstant('{app}\plugins'));
end;

procedure ConfigureOdbcDriverPaths;
var
  Architectures: TArrayOfString;
  Lines: TArrayOfString;
  FileName, Line, DriverPath: String;
  I, J, StartAt, EndAt: Integer;
begin
  SetArrayLength(Architectures, 2);
  Architectures[0] := 'x64';
  Architectures[1] := 'x86';
  for I := 0 to GetArrayLength(Architectures) - 1 do
  begin
    FileName := ExpandConstant('{app}\taos_odbc\') + Architectures[I] + '\win_odbc_install.ini';
    DriverPath := ExpandConstant('{app}\taos_odbc\') + Architectures[I] + '\bin\taos_odbc.dll';
    if LoadTextFilePreserveCompat(FileName, Lines) then
    begin
      for J := 0 to GetArrayLength(Lines) - 1 do
      begin
        Line := Lines[J];
        if Pos('INSTALLDRIVER ', Uppercase(Trim(Line))) = 1 then
        begin
          StartAt := Pos('|DRIVER=', Uppercase(Line));
          if StartAt > 0 then
          begin
            StartAt := StartAt + Length('|DRIVER=');
            EndAt := Pos('|', Copy(Line, StartAt, Length(Line)));
            if EndAt > 0 then
            begin
              EndAt := EndAt + StartAt - 1;
              Lines[J] := Copy(Line, 1, StartAt - 1) + DriverPath + Copy(Line, EndAt, Length(Line));
            end;
          end;
        end;
      end;
      SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
    end;
  end;
end;

procedure WriteOdbcRegistryString(RegistryRoot: Integer; Key, Name, Value: String);
begin
  if not RegWriteStringValue(RegistryRoot, Key, Name, Value) then
    RaiseException('Cannot configure ODBC registry value ' + Key + '\' + Name + '.');
end;

procedure RegisterOdbcDriver(RegistryRoot: Integer; DriverPath: String);
var
  DriverRoot: String;
  UsageCount: Cardinal;
begin
  if not FileExists(DriverPath) then
    RaiseException('Missing ODBC driver ' + DriverPath + '.');
  DriverRoot := 'SOFTWARE\ODBC\ODBCINST.INI\TDengine';
  if not RegQueryDWordValue(RegistryRoot, DriverRoot, 'UsageCount', UsageCount) then
    UsageCount := 1;
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'Driver', DriverPath);
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'Setup', DriverPath);
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'APILevel', '2');
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'ConnectFunctions', 'YYN');
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'DriverODBCVer', '03.51');
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'FileUsage', '0');
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'SQLLevel', '0');
  WriteOdbcRegistryString(RegistryRoot, DriverRoot, 'CPTimeout', '60');
  if not RegWriteDWordValue(RegistryRoot, DriverRoot, 'UsageCount', UsageCount) then
    RaiseException('Cannot configure ODBC driver usage count.');
  WriteOdbcRegistryString(RegistryRoot, 'SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers', 'TDengine', 'Installed');
end;

procedure RegisterOdbcDrivers;
var
  DsnRoot, DriverPath, ExistingDriver, Name: String;
  Names: TArrayOfString;
  Index: Integer;
begin
  if not FileExists(ExpandConstant('{app}\taos_odbc\x64\bin\taos_odbc.dll')) or
     not FileExists(ExpandConstant('{app}\taos_odbc\x86\bin\taos_odbc.dll')) then
    RaiseException('Cannot configure ODBC: both x64 and x86 driver files are required.');
  RegisterOdbcDriver(HKLM64, ExpandConstant('{app}\taos_odbc\x64\bin\taos_odbc.dll'));
  DriverPath := ExpandConstant('{app}\taos_odbc\x86\bin\taos_odbc.dll');
  RegisterOdbcDriver(HKLM32, DriverPath);
  DsnRoot := 'SOFTWARE\ODBC\ODBC.INI';
  if RegKeyExists(HKCU, DsnRoot + '\MyTDengine') then
    if not RegQueryStringValue(HKCU, DsnRoot + '\ODBC Data Sources', 'MyTDengine', ExistingDriver) or
       (CompareText(ExistingDriver, 'TDengine') <> 0) then
    begin
      Log('Preserving existing MyTDengine DSN owned by another driver.');
      exit;
    end;
  WriteOdbcRegistryString(HKCU, DsnRoot + '\ODBC Data Sources', 'MyTDengine', 'TDengine');
  DsnRoot := DsnRoot + '\MyTDengine';
  WriteOdbcRegistryString(HKCU, DsnRoot, 'Driver', DriverPath);
  if not RegValueExists(HKCU, DsnRoot, 'URL') then
    WriteOdbcRegistryString(HKCU, DsnRoot, 'URL', 'http://localhost:6041');
  SetArrayLength(Names, 7);
  Names[0] := 'DB';
  Names[1] := 'CHARSET_ENCODER_FOR_PARAM_BIND';
  Names[2] := 'CHARSET_ENCODER_FOR_COL_BIND';
  Names[3] := 'UNSIGNED_PROMOTION';
  Names[4] := 'TIMESTAMP_AS_IS';
  Names[5] := 'CONN_MODE';
  Names[6] := 'CUSTOMPRODUCT';
  for Index := 0 to GetArrayLength(Names) - 1 do
  begin
    Name := Names[Index];
    if not RegValueExists(HKCU, DsnRoot, Name) then
      WriteOdbcRegistryString(HKCU, DsnRoot, Name, '');
  end;
end;

procedure ConfigureFirstInstallPaths;
var
  ConfigDir, DataDir, LogDir: String;
begin
  if not ConfigureInstallPaths then
    exit;

  ConfigDir := ExpandConstant('{app}\cfg');
  DataDir := ExpandConstant('{app}\data');
  LogDir := ExpandConstant('{app}\log');
  ForceDirectories(DataDir);
  ForceDirectories(LogDir);
  ForceDirectories(DataDir + '\taosx');
  ForceDirectories(DataDir + '\explorer');

  SetTaosConfigPath(ConfigDir + '\taos.cfg', 'dataDir', DataDir);
  SetTaosConfigPath(ConfigDir + '\taos.cfg', 'logDir', LogDir);
  SetTomlPath(ConfigDir + '\taosadapter.toml', '', 'taosConfigDir', ConfigDir);
  SetTomlPath(ConfigDir + '\taosadapter.toml', 'log', 'path', LogDir);
  SetTomlPath(ConfigDir + '\taoskeeper.toml', 'log', 'path', LogDir);
  SetTomlPath(ConfigDir + '\taosx.toml', '', 'data_dir', DataDir + '\taosx');
  SetTomlPath(ConfigDir + '\taosx.toml', 'log', 'path', LogDir);
  SetTomlPath(ConfigDir + '\explorer.toml', '', 'data_dir', DataDir + '\explorer');
  SetTomlPath(ConfigDir + '\explorer.toml', 'log', 'path', LogDir);
end;

procedure UpdateServiceWrapperConfig(FileName, ExecutablePath, Arguments: String);
begin
  ReplaceXmlElementValue(FileName, 'logpath', ExpandConstant('{app}') + '\log');
  ReplaceXmlElementValue(FileName, 'executable', ExecutablePath);
  ReplaceXmlElementValue(FileName, 'arguments', Arguments);
end;

procedure UpdateServiceWrapperPaths;
var
  InstallDir: String;
begin
  InstallDir := ExpandConstant('{app}');
  UpdateServiceWrapperConfig(InstallDir + '\taosx-srv.xml', InstallDir + '\taosx.exe',
    '-c "' + InstallDir + '\cfg\taosx.toml" serve -l 0.0.0.0:6050');
  UpdateServiceWrapperConfig(InstallDir + '\taosx-agent-srv.xml', InstallDir + '\taosx-agent.exe',
    '-c "' + InstallDir + '\cfg\agent.toml"');
  UpdateServiceWrapperConfig(InstallDir + '\taos-explorer-srv.xml', InstallDir + '\taos-explorer.exe',
    '--config "' + InstallDir + '\cfg\explorer.toml"');
end;

function ServiceExists(ServiceName: String): Boolean;
begin
  Result := RegKeyExists(HKEY_LOCAL_MACHINE,
    'SYSTEM\CurrentControlSet\Services\' + ServiceName);
end;

procedure SetWindowsServiceImagePath(ServiceName, ImagePath: String);
var
  ServiceKey: String;
begin
  if not ServiceExists(ServiceName) then
  begin
    Log('Service was not registered, skipping ImagePath update: ' + ServiceName);
    exit;
  end;
  ServiceKey := 'SYSTEM\CurrentControlSet\Services\' + ServiceName;
  if not RegWriteExpandStringValue(HKEY_LOCAL_MACHINE, ServiceKey, 'ImagePath', ImagePath) then
    Log('Failed to update service ImagePath: ' + ServiceName);
end;

procedure UpdateWindowsServiceImagePaths;
var
  InstallDir: String;
begin
  InstallDir := ExpandConstant('{app}');
  SetWindowsServiceImagePath('taosd', '"' + InstallDir + '\taosd.exe" -c "' + InstallDir + '\cfg" --win_service');
  SetWindowsServiceImagePath('taosadapter', '"' + InstallDir + '\taosadapter.exe" -c "' + InstallDir + '\cfg\taosadapter.toml"');
  SetWindowsServiceImagePath('taoskeeper', '"' + InstallDir + '\taoskeeper.exe" -c "' + InstallDir + '\cfg\taoskeeper.toml"');
  SetWindowsServiceImagePath('taosx', '"' + InstallDir + '\taosx-srv.exe"');
  SetWindowsServiceImagePath('taos-explorer', '"' + InstallDir + '\taos-explorer-srv.exe"');
end;

procedure RunServiceCommand(const Description, FileName, Parameters: String);
var
  ResultCode: Integer;
begin
  if not Exec(FileName, Parameters, '', SW_HIDE, ewWaitUntilTerminated, ResultCode) then
  begin
    ServiceRegistrationFailed := True;
    RaiseException('Failed to run ' + Description + '.');
  end;
  if ResultCode <> 0 then
  begin
    ServiceRegistrationFailed := True;
    Log(Description + ' failed with exit code ' + IntToStr(ResultCode));
    RaiseException(Description + ' failed with exit code ' + IntToStr(ResultCode) + '.');
  end;
end;

function GetCustomSetupExitCode: Integer;
begin
  if ServiceRegistrationFailed then
    Result := 1
  else
    Result := 0;
end;

procedure RunOptionalServiceCommand(const Description, FileName, Parameters: String);
var
  ResultCode: Integer;
begin
  if not Exec(FileName, Parameters, '', SW_HIDE, ewWaitUntilTerminated, ResultCode) then
    Log('Failed to run ' + Description)
  else if ResultCode <> 0 then
    Log(Description + ' failed with exit code ' + IntToStr(ResultCode));
end;

function BackupServiceBinaries: String;
var
  InstalledPath, BackupPath, BinaryName: String;
  Index: Integer;
begin
  Result := '';
  SetArrayLength(ServiceFilesTouched, 5);
  ServiceFilesTouched[0] := 'taosd.exe';
  ServiceFilesTouched[1] := 'taosadapter.exe';
  ServiceFilesTouched[2] := 'taoskeeper.exe';
  ServiceFilesTouched[3] := 'taosx-srv.exe';
  ServiceFilesTouched[4] := 'taos-explorer-srv.exe';
  for Index := 0 to GetArrayLength(ServiceFilesTouched) - 1 do
  begin
    BinaryName := ServiceFilesTouched[Index];
    InstalledPath := AddBackslash(InstallPath) + BinaryName;
    BackupPath := ExpandConstant('{tmp}\TDengine-service-backup\') + BinaryName;
    if FileExists(InstalledPath) then
    begin
      if not ForceDirectories(ExtractFileDir(BackupPath)) then
      begin
        Result := 'Cannot create service backup directory.';
        exit;
      end;
      if not FileCopy(InstalledPath, BackupPath, False) then
      begin
        Result := 'Cannot back up service binary ' + BinaryName + '. Close applications using TDengine and retry.';
        exit;
      end;
    end;
  end;
end;

procedure DeinitializeSetup;
var
  Index: Integer;
  BinaryName, InstalledPath, BackupPath: String;
begin
  if ServiceInstallCompleted or not ServiceFilesInstalling then exit;
  for Index := GetArrayLength(ServiceFilesTouched) - 1 downto 0 do
  begin
    BinaryName := ServiceFilesTouched[Index];
    TaskKill(BinaryName);
    InstalledPath := ExpandConstant('{app}\') + BinaryName;
    BackupPath := ExpandConstant('{tmp}\TDengine-service-backup\') + BinaryName;
    if FileExists(BackupPath) then
    begin
      if not FileCopy(BackupPath, InstalledPath, False) then
        Log('ERROR: Failed to restore service binary ' + InstalledPath);
    end
    else if FileExists(InstalledPath) then
      if not DeleteFile(InstalledPath) then
        Log('ERROR: Failed to remove service binary ' + InstalledPath);
  end;
end;

procedure ConfigureServiceRecovery(ServiceName: String);
begin
  RunServiceCommand('configuring recovery actions for service ' + ServiceName,
    ExpandConstant('{sys}\sc.exe'), 'failure ' + ServiceName +
    ' reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0');
  RunServiceCommand('enabling recovery actions for service errors in ' + ServiceName,
    ExpandConstant('{sys}\sc.exe'), 'failureflag ' + ServiceName + ' 1');
end;

procedure EnsureWindowsService(ServiceName, BinaryPath: String);
begin
  if ServiceExists(ServiceName) then
    RunServiceCommand('configuring service ' + ServiceName, ExpandConstant('{sys}\sc.exe'),
      'config ' + ServiceName + ' start= AUTO')
  else
    RunServiceCommand('creating service ' + ServiceName, ExpandConstant('{sys}\sc.exe'),
      'create ' + ServiceName + ' start= AUTO binPath= "' + BinaryPath + '"');
  ConfigureServiceRecovery(ServiceName);
end;

procedure InstallServiceWrapper(ServiceName, WrapperName: String);
var
  WrapperPath: String;
begin
  WrapperPath := ExpandConstant('{app}\') + WrapperName;
  if not FileExists(WrapperPath) then
    exit;

  RunOptionalServiceCommand('stopping service ' + ServiceName, ExpandConstant('{sys}\sc.exe'),
    'stop ' + ServiceName);
  if not ServiceExists(ServiceName) then
    RunServiceCommand('installing service ' + ServiceName, WrapperPath, 'install')
  else
    Log('Service already exists, skipping registration: ' + ServiceName);
  RunServiceCommand('configuring service ' + ServiceName, ExpandConstant('{sys}\sc.exe'),
    'config ' + ServiceName + ' start= AUTO');
  ConfigureServiceRecovery(ServiceName);
end;

procedure InstallWindowsServices;
var
  InstallDir: String;
begin
  InstallDir := ExpandConstant('{app}');
  EnsureWindowsService('taosd', InstallDir + '\taosd.exe');
  EnsureWindowsService('taosadapter', InstallDir + '\taosadapter.exe');
  EnsureWindowsService('taoskeeper', InstallDir + '\taoskeeper.exe');
  InstallServiceWrapper('taosx', 'taosx-srv.exe');
  InstallServiceWrapper('taos-explorer', 'taos-explorer-srv.exe');
  UpdateWindowsServiceImagePaths;
end;

procedure UpdateFinishedPageInstallPath;
begin
  CustomFinishedLabel.Caption := '{#MyProductFullName} has been installed successfully.' + #13#10 + #13#10
    + 'Configure taosd: ' + InstallPath + '\cfg\taos.cfg' + #13#10
    + 'Configure other components: ' + InstallPath + '\cfg' + #13#10 + #13#10
    + 'Start all components: ' + InstallPath + '\start-all.bat' + #13#10
    + 'Stop all components: ' + InstallPath + '\stop-all.bat' + #13#10 + #13#10
    + 'Run the CLI: taos -c "' + InstallPath + '\cfg"' + #13#10 + #13#10
    + 'See ' + InstallPath + '\README.txt for configuration and service commands.';
  CustomFinishedLabel1.Visible := False;
  CustomFinishedLabel2.Visible := False;
  CustomFinishedLabel3.Visible := False;
end;

procedure InitializeWizard;
var
  ComputerName: String;
  AfterID: Integer;
begin
  ExistingInstallDir := GetExistingInstallDir();
  AfterID := wpSelectTasks;
  AfterID := wpInstalling;
  GetPISDKVersionDesc();
  OutputMsgCheckPISDK := CreateOutputMsgMemoPage(AfterID, 'PI SDK Check',
    'The PI connector requires the PI SDK. Install the PI SDK before using this connector.',
    'PI SDK Status', PISDKVersionString);
  AfterID := OutputMsgCheckPISDK.ID;

  InputQueryPage := CreateInputQueryPage(AfterID, 'Public Access Address', '',
    'Enter the IP address or domain name that clients will use to access this server.');
  ComputerName := GetComputerNameString();
  InputQueryPage.Add('&Address:', False);
  InputQueryPage.Values[0] := ComputerName;
  AfterID := InputQueryPage.ID;

  InstallPath := WizardDirValue();
  WizardForm.FinishedLabel.Visible := False;
  WizardForm.WizardBitmapImage2.Visible := False;
  ExtendFinishedPageControl(WizardForm.RunList);
  ExtendFinishedPageControl(WizardForm.NoRadio);
  ExtendFinishedPageControl(WizardForm.YesRadio);
  ExtendFinishedPageControl(WizardForm.FinishedLabel);
  ExtendFinishedPageControl(WizardForm.FinishedHeadingLabel);

  CustomFinishedLabel := TLabel.Create(WizardForm);
  CustomFinishedLabel.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel.Left := WizardForm.FinishedHeadingLabel.Left;
  CustomFinishedLabel.Top := WizardForm.FinishedHeadingLabel.Top + WizardForm.FinishedHeadingLabel.Height + ScaleY(8); // Adjust the top position as needed

  CustomFinishedLabel.WordWrap := True;
  CustomFinishedLabel.Width := WizardForm.FinishedHeadingLabel.Width;

  CustomFinishedLabel.AutoSize := False;
  CustomFinishedLabel.Height := ScaleY(156);

  CustomFinishedLabel1 := TLabel.Create(WizardForm);
  CustomFinishedLabel1.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel1.Left := WizardForm.FinishedHeadingLabel.Left;
  CustomFinishedLabel1.Top := CustomFinishedLabel.Top + CustomFinishedLabel.Height;
  CustomFinishedLabel1.Width := WizardForm.FinishedHeadingLabel.Width div 2;
  CustomFinishedLabel1.Height := ScaleY(160);
  CustomFinishedLabel1.Caption := 'Configure {#MyProductFullName}:'
  + #13#10 + 'Configure taosadapter:'
  + #13#10 + 'Configure taoskeeper:'
  + #13#10 + 'Configure taosx:'
  + #13#10 + 'Configure taos-explorer:'
  + #13#10 + 'Start taosd:'
  + #13#10 + 'Start taosadapter:'
  + #13#10 + 'Start taoskeeper:'
  + #13#10 + 'Start taosx:'
  + #13#10 + 'Start taos-explorer:';


  CustomFinishedLabel2 := TLabel.Create(WizardForm);
  CustomFinishedLabel2.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel2.Left := CustomFinishedLabel1.Left + CustomFinishedLabel1.Width;
  CustomFinishedLabel2.Top := CustomFinishedLabel.Top + CustomFinishedLabel.Height;
  CustomFinishedLabel2.Width := WizardForm.FinishedHeadingLabel.Width div 2;
  CustomFinishedLabel2.Height := ScaleY(160);

  CustomFinishedLabel3 := TLabel.Create(WizardForm);
  CustomFinishedLabel3.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel3.Left := WizardForm.FinishedHeadingLabel.Left;
  CustomFinishedLabel3.Top := CustomFinishedLabel1.Top + CustomFinishedLabel1.Height + ScaleY(4);
  CustomFinishedLabel3.Width := WizardForm.FinishedHeadingLabel.Width;
  CustomFinishedLabel3.Height := ScaleY(32);
  CustomFinishedLabel3.AutoSize := False;
  CustomFinishedLabel3.WordWrap := True;
  UpdateFinishedPageInstallPath;
  WizardForm.Caption := '{#MyProductFullName} {#MyAppVersion} Setup';
  AlignInstallContentToCaption;

end;

procedure CurPageChanged(CurPageID: Integer);
begin
  if (CurPageID = wpSelectDir) and (ExistingInstallDir <> '') then
  begin
    WizardForm.DirEdit.Text := ExistingInstallDir;
    WizardForm.DirEdit.Enabled := False;
    WizardForm.DirBrowseButton.Enabled := False;
  end;
  if CurPageID = wpReady then
    begin
      if WizardForm.ComponentsList.Checked[0] then
        begin
          OPCInstallFileFlag := True;
        end;
      //if WizardForm.ComponentsList.Checked[1] then   // PI Connector
      //  begin
      //    MsgBox('PI Selected.', mbError, MB_OK);
      //  end;
    end;
end;

function IsSilentMode: Boolean;
var
  I: Integer;
  Param: String;
begin
  Result := False;
  for I := 1 to ParamCount do
  begin
    Param := Uppercase(ParamStr(I));
    if (Param = '/SILENT') or (Param = '-SILENT') or (Param = '/VERYSILENT') or (Param = '-VERYSILENT') then
    begin
      Result := True;
      Break;
    end;
  end;
end;

const
  SM_CXSMICON = 49;
  SM_CXICON = 11;
  SM_CXPADDEDBORDER = 92;
  DWMWA_EXTENDED_FRAME_BOUNDS = 9;
  WM_SETICON = $80;
  ICON_SMALL = 0;
  ICON_BIG = 1;
  GWL_EXSTYLE = -20;
  WS_EX_DLGMODALFRAME = $00000001;
  SWP_NOSIZE = $0001;
  SWP_NOMOVE = $0002;
  SWP_NOZORDER = $0004;
  SWP_FRAMECHANGED = $0020;
  WS_CHILD = $40000000;
  WS_VISIBLE = $10000000;
  SS_ICON = $00000003;
  STM_SETICON = $0170;
  IDI_WARNING = 32515;
  IMAGE_ICON = 1;
  LR_SHARED = $8000;

function GetSystemMetrics(nIndex: Integer): Integer;
  external 'GetSystemMetrics@user32.dll stdcall';
function ClientToScreen(hWnd: Longint; var lpPoint: TPoint): Boolean;
  external 'ClientToScreen@user32.dll stdcall';
function GetWindowRect(hWnd: Longint; var lpRect: TRect): Boolean;
  external 'GetWindowRect@user32.dll stdcall';
function DwmGetWindowAttribute(hWnd: Longint; dwAttribute: Cardinal; var pvAttribute: TRect; cbAttribute: Cardinal): Integer;
  external 'DwmGetWindowAttribute@dwmapi.dll stdcall';
function SendMessageCard(hWnd: Longint; Msg: Cardinal; wParam, lParam: Cardinal): Longint;
  external 'SendMessageW@user32.dll stdcall';
function GetWindowLong(hWnd: Longint; nIndex: Integer): Longint;
  external 'GetWindowLongW@user32.dll stdcall';
function SetWindowLong(hWnd: Longint; nIndex: Integer; dwNewLong: Longint): Longint;
  external 'SetWindowLongW@user32.dll stdcall';
function SetWindowPos(hWnd, hWndInsertAfter: Longint; X, Y, cx, cy: Integer; uFlags: Cardinal): Boolean;
  external 'SetWindowPos@user32.dll stdcall';
function LoadImageCard(hInst: Cardinal; lpszName: String; uType, cxDesired, cyDesired: Integer; fuLoad: Cardinal): Cardinal;
  external 'LoadImageW@user32.dll stdcall';
function LoadImageId(hInst: Cardinal; lpszName: Cardinal; uType, cxDesired, cyDesired: Integer; fuLoad: Cardinal): Cardinal;
  external 'LoadImageW@user32.dll stdcall';
function CreateWindowExW(dwExStyle: Cardinal; lpClassName, lpWindowName: string; dwStyle: Cardinal;
  X, Y, nWidth, nHeight: Integer; hWndParent, hMenu, hInstance, lpParam: Cardinal): Cardinal;
  external 'CreateWindowExW@user32.dll stdcall';

procedure ApplyMessageDialogFont(AFont: TFont);
begin
  AFont.Name := 'Segoe UI';
  AFont.Size := 9;
end;

function ControlClientLeft(Control: TControl): Integer;
var
  ParentControl: TControl;
begin
  Result := Control.Left;
  ParentControl := Control.Parent;
  while (ParentControl <> nil) and not (ParentControl is TSetupForm) do
  begin
    Result := Result + ParentControl.Left;
    ParentControl := ParentControl.Parent;
  end;
end;

procedure MoveControlToClientX(Control: TControl; ClientX: Integer);
var
  Delta: Integer;
begin
  Delta := ControlClientLeft(Control) - ClientX;
  Control.Left := Control.Left - Delta;
  Control.Width := Control.Width + Delta;
end;

function CaptionTextLeft(Wnd: Longint): Integer;
var
  Origin: TPoint;
  WindowRect: TRect;
  Border, Pad, FromWindow: Integer;
begin
  Origin.X := 0;
  Origin.Y := 0;
  ClientToScreen(Wnd, Origin);
  WindowRect.Left := 0;
  WindowRect.Top := 0;
  WindowRect.Right := 0;
  WindowRect.Bottom := 0;
  if DwmGetWindowAttribute(Wnd, DWMWA_EXTENDED_FRAME_BOUNDS, WindowRect, 16) <> 0 then
    GetWindowRect(Wnd, WindowRect);
  Border := Origin.X - WindowRect.Left;
  Pad := GetSystemMetrics(SM_CXPADDEDBORDER);
  if Pad < ScaleX(8) then
    Pad := ScaleX(8);
  FromWindow := Pad + GetSystemMetrics(SM_CXSMICON) + ScaleX(8);
  Result := FromWindow - Border;
  if Result < 0 then
    Result := 0;
end;

procedure SetProductWindowIcon(Wnd: Longint);
var
  IconFile: String;
  SmallIcon, LargeIcon: Cardinal;
begin
  IconFile := ExpandConstant('{app}\include\{#MyAppIco}');
  if not FileExists(IconFile) then
    Exit;
  SmallIcon := LoadImageCard(0, IconFile, IMAGE_ICON, GetSystemMetrics(SM_CXSMICON), GetSystemMetrics(SM_CXSMICON), $10);
  LargeIcon := LoadImageCard(0, IconFile, IMAGE_ICON, 0, 0, $10 or $40);
  if SmallIcon <> 0 then
    SendMessageCard(Wnd, WM_SETICON, ICON_SMALL, SmallIcon);
  if LargeIcon <> 0 then
    SendMessageCard(Wnd, WM_SETICON, ICON_BIG, LargeIcon);
end;

procedure ShowUninstallTitleIcon(Wnd: Longint);
var
  ExStyle: Longint;
begin
  ExStyle := GetWindowLong(Wnd, GWL_EXSTYLE);
  SetWindowLong(Wnd, GWL_EXSTYLE, ExStyle and not WS_EX_DLGMODALFRAME);
  SetWindowPos(Wnd, 0, 0, 0, 0, 0,
    SWP_NOMOVE or SWP_NOSIZE or SWP_NOZORDER or SWP_FRAMECHANGED);
  SetProductWindowIcon(Wnd);
end;

procedure AlignInstallContentToCaption;
var
  CaptionX: Integer;
begin
  CaptionX := CaptionTextLeft(WizardForm.Handle) + ScaleX(4);
  WizardForm.WizardBitmapImage.Visible := False;
  WizardForm.WizardBitmapImage2.Visible := False;
  MoveControlToClientX(WizardForm.PageNameLabel, CaptionX);
  MoveControlToClientX(WizardForm.PageDescriptionLabel, CaptionX);
  MoveControlToClientX(WizardForm.InnerNotebook, CaptionX);
  MoveControlToClientX(WizardForm.WelcomeLabel1, CaptionX);
  MoveControlToClientX(WizardForm.WelcomeLabel2, CaptionX);
  MoveControlToClientX(WizardForm.FinishedHeadingLabel, CaptionX);
  MoveControlToClientX(WizardForm.FinishedLabel, CaptionX);
  MoveControlToClientX(CustomFinishedLabel, CaptionX);
end;

procedure AlignUninstallContentToCaption;
var
  CaptionX: Integer;
begin
  UninstallProgressForm.WizardSmallBitmapImage.Visible := False;
  ShowUninstallTitleIcon(UninstallProgressForm.Handle);
  CaptionX := CaptionTextLeft(UninstallProgressForm.Handle);
  MoveControlToClientX(UninstallProgressForm.PageNameLabel, CaptionX);
  MoveControlToClientX(UninstallProgressForm.PageDescriptionLabel, CaptionX);
  MoveControlToClientX(UninstallProgressForm.StatusLabel, CaptionX);
  MoveControlToClientX(UninstallProgressForm.ProgressBar, CaptionX);
end;

procedure DeleteDirectory(const DirPath: string; const Recursive: Boolean; const Confirm: Boolean; const ErrorDialogs: Boolean);
begin
  if DirExists(ExpandConstant(DirPath)) then
    DelTree(ExpandConstant(DirPath), Recursive, Confirm, ErrorDialogs);
end;

function ConfirmPermanentDelete: Boolean;
var
  Form: TSetupForm;
  ContentPanel, ButtonPanel: TPanel;
  PromptLabel: TNewStaticText;
  ConfirmEdit: TNewEdit;
  OkButton, CancelButton: TNewButton;
  Margin, TextLeft, ContentW, BtnW, BtnH, BtnTop, IconSize: Integer;
  IconWnd, WarnIcon: Cardinal;
begin
  Result := False;
  Margin := ScaleX(12);
  IconSize := GetSystemMetrics(SM_CXICON);
  if IconSize < ScaleX(32) then
    IconSize := ScaleX(32);
  BtnW := ScaleX(75);
  BtnH := ScaleY(23);

#if VER >= EncodeVer(6, 6, 0)
  Form := CreateCustomForm(460, 0, False, False);
#else
  Form := CreateCustomForm;
#endif
  try
    Form.Caption := '{#MyProductFullName} {#MyAppVersion} Uninstall';
    Form.ClientWidth := ScaleX(460);
    Form.BorderStyle := bsDialog;
    Form.Position := poScreenCenter;
    Form.Color := clWindow;
    ApplyMessageDialogFont(Form.Font);
    ShowUninstallTitleIcon(Form.Handle);

    ContentPanel := TPanel.Create(Form);
    ContentPanel.Parent := Form;
    ContentPanel.SetBounds(0, 0, Form.ClientWidth, 0);
    ContentPanel.BevelOuter := bvNone;
    ContentPanel.Color := clWindow;
    ContentPanel.ParentBackground := False;
    ApplyMessageDialogFont(ContentPanel.Font);

    TextLeft := Margin + IconSize + ScaleX(12);
    ContentW := Form.ClientWidth - TextLeft - Margin;
    IconWnd := CreateWindowExW(0, 'STATIC', '', WS_CHILD or WS_VISIBLE or SS_ICON,
      Margin, ScaleY(16), IconSize, IconSize, ContentPanel.Handle, 0, 0, 0);
    WarnIcon := LoadImageId(0, IDI_WARNING, IMAGE_ICON, IconSize, IconSize, LR_SHARED);
    if (IconWnd <> 0) and (WarnIcon <> 0) then
      SendMessageCard(IconWnd, STM_SETICON, WarnIcon, 0);

    PromptLabel := TNewStaticText.Create(Form);
    PromptLabel.Parent := ContentPanel;
    PromptLabel.Left := TextLeft;
    PromptLabel.Top := ScaleY(16);
    PromptLabel.Width := ContentW;
    PromptLabel.AutoSize := True;
    PromptLabel.WordWrap := True;
    ApplyMessageDialogFont(PromptLabel.Font);
    PromptLabel.Caption :=
      'This will permanently delete all configuration, data, and log files.' + #13#10 + #13#10 +
      'Type the lowercase word "confirm" below to continue.';

    ConfirmEdit := TNewEdit.Create(Form);
    ConfirmEdit.Parent := ContentPanel;
    ConfirmEdit.SetBounds(TextLeft, PromptLabel.Top + PromptLabel.Height + ScaleY(12),
      ContentW, ScaleY(25));
    ApplyMessageDialogFont(ConfirmEdit.Font);

    ContentPanel.Height := ConfirmEdit.Top + ConfirmEdit.Height + ScaleY(16);
    if ContentPanel.Height < ScaleY(16) + IconSize + ScaleY(16) then
      ContentPanel.Height := ScaleY(16) + IconSize + ScaleY(16);

    ButtonPanel := TPanel.Create(Form);
    ButtonPanel.Parent := Form;
    ButtonPanel.SetBounds(0, ContentPanel.Height, Form.ClientWidth, ScaleY(44));
    ButtonPanel.BevelOuter := bvNone;
    ButtonPanel.Color := clBtnFace;
    ButtonPanel.ParentBackground := False;
    BtnTop := (ButtonPanel.Height - BtnH) div 2;

    CancelButton := TNewButton.Create(Form);
    CancelButton.Parent := ButtonPanel;
    CancelButton.Caption := SetupMessage(msgButtonCancel);
    CancelButton.ModalResult := mrCancel;
    CancelButton.Cancel := True;
    CancelButton.SetBounds(Form.ClientWidth - Margin - BtnW, BtnTop, BtnW, BtnH);
    ApplyMessageDialogFont(CancelButton.Font);

    OkButton := TNewButton.Create(Form);
    OkButton.Parent := ButtonPanel;
    OkButton.Caption := SetupMessage(msgButtonOK);
    OkButton.ModalResult := mrOk;
    OkButton.Default := True;
    OkButton.SetBounds(CancelButton.Left - ScaleX(8) - BtnW, BtnTop, BtnW, BtnH);
    ApplyMessageDialogFont(OkButton.Font);

    Form.ClientHeight := ContentPanel.Height + ButtonPanel.Height;
    Form.ActiveControl := ConfirmEdit;
    if Form.ShowModal <> mrOk then
      Exit;
    if ConfirmEdit.Text = 'confirm' then
      Result := True
    else
      MsgBox('The confirmation word was incorrect, so your configuration, data, and log files were kept.',
        mbInformation, MB_OK);
  finally
    Form.Free;
  end;
end;

procedure PromptUninstallDataChoice;
var
  KeepData: Integer;
begin
  SilentMode := IsSilentMode;
  if SilentMode then
  begin
    DeleteAllData := True;
    Exit;
  end;

  DeleteAllData := False;
  KeepData := MsgBox(
    'Do you want to keep your configuration, data, and log files?' + #13#10 + #13#10 +
    'Click Yes to keep them.' + #13#10 +
    'Click No to delete them permanently.',
    mbConfirmation, MB_YESNO or MB_DEFBUTTON1);
  if KeepData = IDNO then
    DeleteAllData := ConfirmPermanentDelete;
end;

function InitializeUninstall: Boolean;
begin
  DeleteAllData := IsSilentMode;
  Result := True;
end;

procedure InitializeUninstallProgressForm;
begin
  UninstallProgressForm.Left := -10000;
  UninstallProgressForm.Top := -10000;
  PromptUninstallDataChoice;
  UninstallProgressForm.Position := poScreenCenter;
  UninstallProgressForm.Caption := '{#MyProductFullName} {#MyAppVersion} Uninstall';
  UninstallProgressForm.PageNameLabel.Caption := 'Uninstalling {#MyProductFullName}';
  UninstallProgressForm.PageDescriptionLabel.Caption :=
    'Please wait while {#MyProductFullName} is removed from your computer.';
  UninstallProgressForm.StatusLabel.Caption := 'Preparing to uninstall...';
  AlignUninstallContentToCaption;
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
begin
  case CurUninstallStep of
    usUninstall:
      begin
        UnregisterOracleFQRuntime;
        UninstallProgressForm.StatusLabel.Caption := 'Stopping TDengine services...';
        UninstallProgressForm.Refresh;
        TaskKill('taoskeeper.exe');
        TaskKill('taos-explorer-srv.exe');
        TaskKill('taosx-srv.exe');
        TaskKill('taosadapter.exe');
        TaskKill('taosd.exe');
        TaskKill('taos.exe');
        TaskKill('taosBenchmark.exe');
        TaskKill('taosdump.exe');
        TaskKill('xnoded.exe');
        if not RemoveExtensionResources(ExpandConstant('{app}')) then
          Log('Some extension resources could not be removed.');
        UninstallProgressForm.StatusLabel.Caption := 'Removing {#MyProductFullName}...';
        UninstallProgressForm.Refresh;
      end;
    usPostUninstall:
      begin
        if FileExists(ExpandConstant('{app}\taosd.exe')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\taosd.exe'), 10);
          end;

        if FileExists(ExpandConstant('{app}\taosx.exe')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\taosx.exe'), 5);
          end;

        if FileExists(ExpandConstant('{app}\taosadapter.exe')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\taosadapter.exe'), 10);
          end;

        if FileExists(ExpandConstant('{app}\taosnative.dll')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\taosnative.dll'), 10);
          end;

        if FileExists(ExpandConstant('{app}\pthreadVC3.dll')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\pthreadVC3.dll'), 10);
          end;

        if FileExists(ExpandConstant('{app}\.taos_history')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\.taos_history'), 5);
          end;

        if FileExists(ExpandConstant('{app}\output.txt')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\output.txt'), 5);
          end;
        if DeleteAllData then
        begin
          DeleteDirectory('{app}\cfg', True, True, True);
          DeleteDirectory('{app}\log', True, True, True);
          DeleteDirectory('{app}\data', True, True, True);
        end;
    end;
  end;
end;

function DeleteOdbcDsnRegistry: Boolean;
begin
  RegDeleteKeyIncludingSubkeys(HKCU, 'SOFTWARE\ODBC\ODBC.INI\TAOS_ODBC_DSN');
  RegDeleteKeyIncludingSubkeys(HKCU, 'SOFTWARE\ODBC\ODBC.INI\TAOS_ODBC_WS_DSN');

  RegDeleteValue(HKCU, 'SOFTWARE\ODBC\ODBC.INI\ODBC Data Sources', 'TAOS_ODBC_DSN');
  RegDeleteValue(HKCU, 'SOFTWARE\ODBC\ODBC.INI\ODBC Data Sources', 'TAOS_ODBC_WS_DSN');

  Result := True;
end;

procedure DeleteOwnedOdbcDriver(RegistryRoot: Integer; DriverRoot: String);
var
  DriverPath, AppPrefix: String;
begin
  AppPrefix := AddBackslash(ExpandConstant('{app}'));
  if RegQueryStringValue(RegistryRoot, DriverRoot + '\TDengine', 'Driver', DriverPath) then
    if Pos(Uppercase(AppPrefix), Uppercase(DriverPath)) = 1 then
    begin
      RegDeleteKeyIncludingSubkeys(RegistryRoot, DriverRoot + '\TDengine');
      RegDeleteValue(RegistryRoot, DriverRoot + '\ODBC Drivers', 'TDengine');
    end;
end;

function DeleteOdbcDriverRegistry: Boolean;
begin
  DeleteOwnedOdbcDriver(HKLM64, 'SOFTWARE\ODBC\ODBCINST.INI');
  DeleteOwnedOdbcDriver(HKLM64, 'SOFTWARE\Wow6432Node\ODBC\ODBCINST.INI');
  // Delete 64-bit ODBC driver registry
  RegDeleteKeyIncludingSubkeys(HKLM64, 'SOFTWARE\ODBC\ODBCINST.INI\TAOS_ODBC_DRIVER');
  RegDeleteValue(HKLM64, 'SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers', 'TAOS_ODBC_DRIVER');

  // Delete 32-bit ODBC driver registry
  RegDeleteKeyIncludingSubkeys(HKLM64, 'SOFTWARE\Wow6432Node\ODBC\ODBCINST.INI\TAOS_ODBC_DRIVER');
  RegDeleteValue(HKLM64, 'SOFTWARE\Wow6432Node\ODBC\ODBCINST.INI\ODBC Drivers', 'TAOS_ODBC_DRIVER');

  Result := True;
end;

procedure DeinitializeUninstall();
begin
	DeleteOdbcDsnRegistry();
	DeleteOdbcDriverRegistry();
  RemovePath(ExpandConstant('{app}'));
end;

function ShouldInstallOPC: Boolean;
begin
  Result := OPCInstallFileFlag;
end;

procedure PrepareInstalledPaths;
begin
  ConfigureFirstInstallPaths;
  ConfigurePluginDirectory;
  UpdateServiceWrapperPaths;
end;

procedure CurStepChanged(CurStep: TSetupStep);
begin
  if CurStep = ssInstall then
    ServiceFilesInstalling := True;
  if CurStep = ssPostInstall then
  begin
    try
      RegisterOracleFQRuntime;
      RemoveLegacyOracleCopies;
      PrepareInstalledPaths;
      ConfigureOdbcDriverPaths;
      RegisterOdbcDrivers;
      InstallWindowsServices;
      UpdateFinishedPageInstallPath;
      AddMonitorFqdnIfNotExists;
      ServiceInstallCompleted := not ServiceRegistrationFailed;
    except
      ServiceRegistrationFailed := True;
      RaiseException(GetExceptionMessage);
    end;
  end;
end;

[InstallDelete]
; Server replaces legacy TSDB and current Client program groups.
Name: "{commonprograms}\TDengine"; Type: filesandordirs
Name: "{commonprograms}\TDengine TSDB Client"; Type: filesandordirs
Name: "{commondesktop}\Taos Shell.lnk"; Type: files

[UninstallDelete]
Name: {app}\.package-info.ini; Type: files
Name: {app}\share\tsdb-docs; Type: dirifempty
Name: {app}\driver; Type: filesandordirs
Name: {app}\connector; Type: filesandordirs
Name: {app}\examples; Type: filesandordirs
Name: {app}\include; Type: filesandordirs
Name: {app}\plugins\pi; Type: filesandordirs
Name: {app}\plugins\opc; Type: filesandordirs
Name: {app}\plugins\mqtt; Type: filesandordirs
Name: {app}\plugins\influxdb; Type: filesandordirs
Name: {app}\plugins\opentsdb; Type: filesandordirs

[UninstallRun]
RunOnceId: "stopall"; Filename: {app}\stop-all.bat; Flags: runhidden
RunOnceId: "stoptaoskeeper"; Filename: {sys}\sc.exe; Parameters: "stop taoskeeper" ; Flags: runhidden
RunOnceId: "deltaoskeeper"; Filename: {sys}\sc.exe; Parameters: "delete taoskeeper" ; Flags: runhidden
RunOnceId: "stoptaosadapter"; Filename: {sys}\sc.exe; Parameters: "stop taosadapter" ; Flags: runhidden
RunOnceId: "deltaosadapter"; Filename: {sys}\sc.exe; Parameters: "delete taosadapter" ; Flags: runhidden
RunOnceId: "stoptaosx"; Filename: {sys}\sc.exe; Parameters: "stop taosx" ; Flags: runhidden
RunOnceId: "stoptaos-explorer"; Filename: {sys}\sc.exe; Parameters: "stop taos-explorer" ; Flags: runhidden
RunOnceId: "deltaosx"; Filename: "{app}\\taosx-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "deltaosx-agent"; Filename: "{app}\\taosx-agent-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "deltaos-explorer"; Filename: "{app}\\taos-explorer-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "stoptaosd"; Filename: {sys}\sc.exe; Parameters: "stop taosd" ; Flags: runhidden
RunOnceId: "deltaosd"; Filename: {sys}\sc.exe; Parameters: "delete taosd" ; Flags: runhidden

RunOnceId: "uninstall"; Filename: "{uninstallexe}"; Parameters: "/SILENT"; Check: fileexists('{uninstallexe}')
RunOnceId: "removeopc1"; Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " /u ""{app}\plugins\opc\gbda_aut.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC
RunOnceId: "removeopc2"; Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " /u ""{app}\plugins\opc\gbhda_aw.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC

[Tasks]
; Legacy Taos Shell shortcut task retained for compatibility reference only.
; Name: "desktopicon";Description: "{cm:CreateDesktopIcon}"; GroupDescription:"{cm:AdditionalIcons}"; Flags: checkablealone

[Icons]
; Keep the legacy Taos Shell definitions for reference only.
; Name:"{group}\Taos Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "taos.exe" ; IconFilename: "{app}\include\{#MyAppIco}"
; Name:"{group}\Open {#CusName} Directory"; Filename: "{app}\"
; Name: "{group}\Uninstall {#MyAppName}"; Filename: "{uninstallexe}" ; IconFilename: "{app}\include\{#MyAppIco}"
; Name:"{commondesktop}\Taos Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "taos.exe" ; Tasks: desktopicon; WorkingDir: "{app}" ; IconFilename: "{app}\include\{#MyAppIco}"
Name: "{group}\Uninstall TDengine TSDB"; Filename: "{uninstallexe}"; IconFilename: "{app}\include\{#MyAppIco}"
Name: "{group}\TDengine TSDB"; Filename: "http://localhost:6060"; IconFilename: "{app}\include\{#MyAppIco}"
Name: "{group}\Log Folder"; Filename: "{win}\explorer.exe"; Parameters: "/e,""{app}\log"""; IconFilename: "{sys}\shell32.dll"; IconIndex: 4
Name: "{group}\Configuration Folder"; Filename: "{win}\explorer.exe"; Parameters: "/e,""{app}\cfg"""; IconFilename: "{sys}\shell32.dll"; IconIndex: 4
Name: "{commondesktop}\TDengine TSDB"; Filename: "http://localhost:6060"; IconFilename: "{app}\include\{#MyAppIco}"


[Messages]
SelectDirLabel3=If the selected path does not end with TDengine, Setup creates a TDengine subdirectory there.
UninstallAppFullTitle={#MyProductFullName} {#MyAppVersion} Uninstall
ConfirmUninstall=Are you sure you want to uninstall {#MyProductFullName}?
