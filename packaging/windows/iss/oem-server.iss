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
#define MyAppPublisher "taosdata"
#define MyAppURL "http://www.taosdata.com/"
#define MyAppBeforeInstallTxt "..\windows\windows_before_install.txt"
;#define MyAppIco "favicon.ico"
;#define MyAppInstallDir "C:\TDengine"
#define MyAppOutputDir "./"
#define MyAppSourceDir "C:\TDengine"
;#define MyAppAllFile "\*"
#define MyAppCfgName "\cfg\*"
#define MyAppDriverName "\driver\*"
#define MyAppConnectorName "\connector\*"
#define MyAppExamplesName "\examples\*"
#define MyAppIncludeName "\include\*"
#define MyAppPluginsName "\plugins\*"
#define MyAppExeName "\*.exe"
#define MyAppTaosExeName "\taos.bat"
#define MyAppTaosdemoExeName "\taosBenchmark.exe"
#define MyAppDLLName "\*.dll"
;#define MyAppVersion "3.0"
;#define MyAppInstallName "TDengine"
[Setup]
SourceDir={#MyInternalPackagingDir}oem_release_cfg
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
DefaultGroupName={#MyAppName}
DisableProgramGroupPage=yes
InfoBeforeFile={#MyAppBeforeInstallTxt}
OutputDir={#MyAppOutputDir}
OutputBaseFilename={#MyAppInstallName}
SetupIconFile={#MyAppIco}
Compression=lzma
CloseApplications=force
SolidCompression=yes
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
Source: ..\windows\taos.bat; DestDir: "{app}\include"; Flags: igNoreversion;
Source: {#CusPrompt}.ico; DestDir: "{app}\include"; Flags: igNoreversion;
Source: ..\windows\start-all.bat; DestDir: "{app}"; Flags: igNoreversion;
Source: ..\windows\reconcile-tsdb-nodes.ps1; DestDir: "{app}"; Flags: ignoreversion;
Source: ..\windows\stop-all.bat; DestDir: "{app}"; Flags: igNoreversion;
Source: {#MyAppSourceDir}\{#CusPrompt}.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}Benchmark.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}Benchmark.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}dump.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}dump.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}d.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}d.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}adapter.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}adapter.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}keeper.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}keeper.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}x.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}x.exe')
Source: {#MyAppSourceDir}\xnoded.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('xnoded.exe')
Source: {#MyAppSourceDir}\{#CusPrompt}-explorer.exe; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs; BeforeInstall: TaskKill('{#CusPrompt}-explorer.exe')
Source: {#MyAppSourceDir}{#MyAppDLLName}; DestDir: "{win}\System32"; Excludes: "mimalloc*.dll,caching_sha2_password.dll,sha256_password.dll,client_ed25519.dll,dialog.dll,mysql_clear_password.dll,pvio_shmem.dll,libmariadb*.dll,libmysqlclient*.dll,libpq*.dll,libssl*.dll,libcrypto*.dll,libintl*.dll,libiconv*.dll,libwinpthread*.dll,taos_ext_influx_arrow*.dll"; Flags: igNoreversion recursesubdirs createallsubdirs 64bit;Check:IsWin64;
Source: {#MyAppSourceDir}\mimalloc-LICENSE.txt; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\set_taos_malloc.ps1; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\append\opc_gdba_32\*; DestDir: "{#OPCGdbaInstallPath}\"; Flags: uninsneveruninstall onlyifdoesntexist skipifsourcedoesntexist; Check: ShouldInstallOPC
Source: {#MyAppSourceDir}{#MyAppCfgName}; DestDir: "{app}\cfg"; Excludes: "snode_flag,xnode_flag"; Flags: igNoreversion recursesubdirs createallsubdirs onlyifdoesntexist uninsneveruninstall
Source: {#MyAppSourceDir}{#MyAppDriverName}; DestDir: "{app}\driver"; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}{#MyAppConnectorName}; DestDir: "{app}\connector"; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}{#MyAppExamplesName}; DestDir: "{app}\examples"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppIncludeName}; DestDir: "{app}\include"; Excludes: "taos.bat"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\plugins\*; DestDir: "{app}\plugins"; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}\{#CusPrompt}_odbc\*; DestDir: "{app}\{#CusPrompt}_odbc"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppExeName}; DestDir: "{app}"; Excludes: {#MyAppExcludeSource} ; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppTaosdemoExeName}; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\*.dll; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}\*.xml; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs

[Components]
Name: "component"; Description: "OPC DLL(OPC Data Access Auto Interface)              http://www.gray-box.net/daawrapper.php?lang=en";

[run]
Filename: {sys}\sc.exe; Parameters: "create {#CusPrompt}d start= AUTO binPath= ""{app}\{#CusPrompt}d.exe"""; Flags: runhidden; BeforeInstall: PrepareInstalledPaths
Filename: {sys}\sc.exe; Parameters: "create {#CusPrompt}adapter start= AUTO binPath= ""{app}\{#CusPrompt}adapter.exe"""; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "create {#CusPrompt}keeper start= AUTO binPath= ""{app}\{#CusPrompt}keeper.exe"""; Flags: runhidden
; sc create fails on upgrade, so keep the existing services and update their
; startup mode before UpdateWindowsServiceImagePaths sets the complete command.
Filename: {sys}\sc.exe; Parameters: "config {#CusPrompt}d start= AUTO"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "config {#CusPrompt}adapter start= AUTO"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "config {#CusPrompt}keeper start= AUTO"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failure {#CusPrompt}d reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failureflag {#CusPrompt}d 1"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failure {#CusPrompt}adapter reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failureflag {#CusPrompt}adapter 1"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failure {#CusPrompt}keeper reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "failureflag {#CusPrompt}keeper 1"; Flags: runhidden
Filename: "{cmd}"; Parameters: "/c ""echo monitorFqdn %computername% >> {app}\\cfg\\{#CusPrompt}.cfg""" ; Flags: runhidden
; Install missing WinSW services, then force existing services to the selected path.
Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}x"; Flags: runhidden
Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}-explorer"; Flags: runhidden
Filename: "{app}\{#CusPrompt}x-srv.exe"; Parameters: "install"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}x-srv.exe'))
Filename: "{app}\{#CusPrompt}-explorer-srv.exe"; Parameters: "install" ; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}-explorer-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "config {#CusPrompt}x start= AUTO"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}x-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "config {#CusPrompt}-explorer start= AUTO"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}-explorer-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "failure {#CusPrompt}x reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}x-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "failureflag {#CusPrompt}x 1"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}x-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "failure {#CusPrompt}-explorer reset= 3600 actions= restart/10000/restart/30000/restart/90000/restart/180000/restart/300000//0"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}-explorer-srv.exe'))
Filename: {sys}\sc.exe; Parameters: "failureflag {#CusPrompt}-explorer 1"; Flags: runhidden; Check: FileExists(ExpandConstant('{app}\{#CusPrompt}-explorer-srv.exe'))
Filename: "{cmd}"; Parameters: "/c exit /b 0"; Flags: runhidden; AfterInstall: UpdateWindowsServiceImagePaths
Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " ""{#OPCGdbaInstallPath}\gbda_aut.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC
Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " ""{#OPCGdbaInstallPath}\gbhda_aw.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC
;Filename: "C:\Windows\System32\odbcconf.exe"; Parameters: " /S /F win_odbc_install.ini"; WorkingDir: "{app}\{#CusPrompt}_odbc\x64"; Flags: runhidden; StatusMsg: "Configuring ODBC x64"
;Filename: "C:\Windows\SysWOW64\odbcconf.exe"; Parameters: " /S /F win_odbc_install.ini"; WorkingDir: "{app}\{#CusPrompt}_odbc\x86"; Flags: runhidden; StatusMsg: "Configuring ODBC x86"


[Registry]
Root: HKLM; Subkey: "SYSTEM\CurrentControlSet\Control\Session Manager\Environment"; \
    ValueType: expandsz; ValueName: "Path"; ValueData: "{olddata};{app}"; \
    Check: NeedsAddPath(ExpandConstant('{app}'))

[Code]
#include "vc_redist_code.issinc"
#include "fq_runtime_code.issinc"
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
  RemainingPath: string;
  PathEntry: string;
  Separator: Integer;
begin
  Result := True;
  if not RegQueryStringValue(HKEY_LOCAL_MACHINE,
    'SYSTEM\CurrentControlSet\Control\Session Manager\Environment',
    'Path', OrigPath)
  then begin
    exit;
  end;

  NewPath := '';
  RemainingPath := OrigPath;
  while RemainingPath <> '' do
  begin
    Separator := Pos(';', RemainingPath);
    if Separator = 0 then
    begin
      PathEntry := RemainingPath;
      RemainingPath := '';
    end
    else
    begin
      PathEntry := Copy(RemainingPath, 1, Separator - 1);
      Delete(RemainingPath, 1, Separator);
    end;

    if (PathEntry <> '') and (CompareText(PathEntry, Param) <> 0) then
    begin
      if NewPath <> '' then
        NewPath := NewPath + ';';
      NewPath := NewPath + PathEntry;
    end;
  end;

  if NewPath <> OrigPath then
    Result := RegWriteExpandStringValue(HKEY_LOCAL_MACHINE,
      'SYSTEM\CurrentControlSet\Control\Session Manager\Environment',
      'Path', NewPath);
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
  CheckOk: Boolean;
begin
  ServiceName := '';
  if FileName = '{#CusPrompt}d.exe' then
    ServiceName := '{#CusPrompt}d'
  else if FileName = '{#CusPrompt}adapter.exe' then
    ServiceName := '{#CusPrompt}adapter'
  else if FileName = '{#CusPrompt}keeper.exe' then
    ServiceName := '{#CusPrompt}keeper'
  else if FileName = '{#CusPrompt}x.exe' then
    ServiceName := '{#CusPrompt}x'
  else if FileName = '{#CusPrompt}-explorer.exe' then
    ServiceName := '{#CusPrompt}-explorer';

  if ServiceName <> '' then
  begin
    Exec('sc.exe', ' stop ' + ServiceName, '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
    Exec('sc.exe', ' delete ' + ServiceName, '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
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
  OutputMsgCheckJava: TOutputMsgMemoWizardPage;
  InputQueryPage: TInputQueryWizardPage;
  OutputMsgCheckPISDK: TOutputMsgMemoWizardPage;
  JavaVersionString: String;
  PISDKVersionString: string;
  JavaReady: Boolean;
  OPCInstallFileFlag: Boolean;
  ExplorerAddInput: string;
  CustomFinishedLabel: TLabel;
  CustomFinishedLabel1: TLabel;
  CustomFinishedLabel2: TLabel;
  CustomFinishedLabel3: TLabel;
  SilentMode: Boolean;

function LoadTextFilePreserveCompat(FileName: String; var Lines: TArrayOfString): Boolean;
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

function ConfigKeyMatches(const Line, Key: String): Boolean;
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

var
  InstallPath: String;
  ConfigureInstallPaths: Boolean;
  ExistingInstallDir: String;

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

    if InSection and ConfigKeyMatches(Line, Key) then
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
    if ConfigKeyMatches(Lines[I], Key) then
    begin
      Lines[I] := Key + ' @' + Value + '@';
      Found := True;
      break;
    end;
  if not Found then
    InsertConfigLine(Lines, GetArrayLength(Lines), Key + ' @' + Value + '@');
  SaveStringsToUTF8FileWithoutBOM(FileName, Lines);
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
  ForceDirectories(DataDir + '\{#CusPrompt}x');
  ForceDirectories(DataDir + '\explorer');

  SetTaosConfigPath(ConfigDir + '\{#CusPrompt}.cfg', 'dataDir', DataDir);
  SetTaosConfigPath(ConfigDir + '\{#CusPrompt}.cfg', 'logDir', LogDir);
  SetTomlPath(ConfigDir + '\{#CusPrompt}adapter.toml', '', 'taosConfigDir', ConfigDir);
  SetTomlPath(ConfigDir + '\{#CusPrompt}adapter.toml', 'log', 'path', LogDir);
  SetTomlPath(ConfigDir + '\{#CusPrompt}keeper.toml', 'log', 'path', LogDir);
  SetTomlPath(ConfigDir + '\{#CusPrompt}x.toml', '', 'data_dir', DataDir + '\{#CusPrompt}x');
  SetTomlPath(ConfigDir + '\{#CusPrompt}x.toml', 'log', 'path', LogDir);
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
  UpdateServiceWrapperConfig(InstallDir + '\{#CusPrompt}x-srv.xml', InstallDir + '\{#CusPrompt}x.exe',
    '-c "' + InstallDir + '\cfg\{#CusPrompt}x.toml" serve -l 0.0.0.0:6050');
  UpdateServiceWrapperConfig(InstallDir + '\{#CusPrompt}-explorer-srv.xml', InstallDir + '\{#CusPrompt}-explorer.exe',
    '--config "' + InstallDir + '\cfg\explorer.toml"');
end;

procedure SetWindowsServiceImagePath(ServiceName, ImagePath: String);
var
  ServiceKey: String;
begin
  ServiceKey := 'SYSTEM\CurrentControlSet\Services\' + ServiceName;
  if not RegKeyExists(HKEY_LOCAL_MACHINE, ServiceKey) then
  begin
    Log('Service was not registered, skipping ImagePath update: ' + ServiceName);
    exit;
  end;
  if not RegWriteExpandStringValue(HKEY_LOCAL_MACHINE, ServiceKey, 'ImagePath', ImagePath) then
    Log('Failed to update service ImagePath: ' + ServiceName);
end;

procedure UpdateWindowsServiceImagePaths;
var
  InstallDir: String;
begin
  InstallDir := ExpandConstant('{app}');
  SetWindowsServiceImagePath('{#CusPrompt}d', '"' + InstallDir + '\{#CusPrompt}d.exe" -c "' + InstallDir + '\cfg" --win_service');
  SetWindowsServiceImagePath('{#CusPrompt}adapter', '"' + InstallDir + '\{#CusPrompt}adapter.exe" -c "' + InstallDir + '\cfg\{#CusPrompt}adapter.toml"');
  SetWindowsServiceImagePath('{#CusPrompt}keeper', '"' + InstallDir + '\{#CusPrompt}keeper.exe" -c "' + InstallDir + '\cfg\{#CusPrompt}keeper.toml"');
  SetWindowsServiceImagePath('{#CusPrompt}x', '"' + InstallDir + '\{#CusPrompt}x-srv.exe"');
  SetWindowsServiceImagePath('{#CusPrompt}-explorer', '"' + InstallDir + '\{#CusPrompt}-explorer-srv.exe"');
end;

function NormalizeInstallDir(InstallDir: string): string;
begin
  InstallDir := RemoveBackslashUnlessRoot(InstallDir);
  if CompareText(ExtractFileName(InstallDir), '{#CusName}') = 0 then
    Result := InstallDir
  else
    Result := AddBackslash(InstallDir) + '{#CusName}';
end;

function GetExistingInstallDir: String;
var
  AppPath: String;
begin
  Result := '';
  if RegQueryStringValue(HKEY_LOCAL_MACHINE, 'SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall\{A0F7A93C-79C4-485D-B2B8-F0D03DF42FAB}_is1', 'Inno Setup: App Path', AppPath) and DirExists(AppPath) then
    Result := RemoveBackslashUnlessRoot(AppPath);
end;

procedure NormalizeInstallDirectory;
begin
  if WizardForm.DirEdit.Text <> '' then
    WizardForm.DirEdit.Text := NormalizeInstallDir(WizardForm.DirEdit.Text);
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
      ReplaceLineInFile(ExpandConstant('{app}\cfg\') + '{#CusPrompt}x.toml', 'localhost', ExplorerAddInput);
    end;
  end;
  Result := True;
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  Result := EnsureFQRuntime(NeedsRestart);
  if Result <> '' then exit;
  NormalizeInstallDirectory;
  if (ExistingInstallDir <> '') and (CompareText(WizardDirValue(), ExistingInstallDir) <> 0) then
  begin
    Result := 'An existing {#CusName} installation was found at ' + ExistingInstallDir + '.' + #13#10 + #13#10 + 'To prevent service and configuration conflicts, this upgrade must use the existing installation directory.';
    exit;
  end;
  if ExistingInstallDir <> '' then WizardForm.DirEdit.Text := ExistingInstallDir;
  InstallPath := WizardDirValue();
  ConfigureInstallPaths := not FileExists(InstallPath + '\cfg\{#CusPrompt}.cfg');
  Result := '';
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
          MsgBox('Error copying file.', mbError, MB_OK);
        end;
      end;
end;

function CheckJavaVersion(version: string): Boolean;
var
  tokens: TStringList;
  major: Integer;
begin
  // Split the version number string into a major version number.
  tokens := TStringList.Create;
  try
    tokens.StrictDelimiter := True;
    tokens.Delimiter := '.';
    tokens.DelimitedText := version;
    if tokens.Count < 2 then
    begin
      Result := False; // The version number format is incorrect, return false.
      Exit;
    end;
    major := StrToIntDef(tokens[0], -1);
    if (major >= 17) then
    begin
      Result := True; // The version number is greater than or equal to 17, return True.
      Exit;
    end;
    Result := False; // The version number is less than 17, return False.
  finally
    tokens.Free;
  end;
end;

function GetJavaVersionDesc(): String;
var
  ResultCode: Integer;
  JavaVersion: String;
  OutputFile: string;
  OutputText: AnsiString;
  FileContent: TArrayOfString;
  StartIndex: Integer;
  EndIndex:   Integer;
  i: Integer;
begin
  Log('InitializeSetup called');
  OutputFile := ExpandConstant('{tmp}\java_version.txt');
  if not ExecAsOriginalUser('cmd.exe', '/c java -version >> "'+ OutputFile + '" 2>&1', '', SW_HIDE, ewWaitUntilTerminated, ResultCode) then
  begin
    JavaVersionString := 'JAVA 17+ required.' + #13#10 + 'No Java version found.';
  end
  else
  begin
    LoadStringsFromFile(OutputFile, FileContent);
    JavaReady := False;
    for i := 0 to High(FileContent) do
    begin
      OutputText := FileContent[i];

      StartIndex := Pos('"', OutputText);
      EndIndex := Pos('"', Copy(OutputText, StartIndex+1, Length(OutputText)-StartIndex));
      JavaVersion := Copy(OutputText, StartIndex+1, EndIndex-1);
      if CheckJavaVersion(JavaVersion) then
      begin
        JavaReady := True;
        Break;
      end;
    end;
    if JavaReady = True then
    begin
        JavaVersionString := 'JAVA 17+ required' + #13#10 + JavaVersion + ' has been installed.' + #13#10 + 'OK.';
    end
    else
    begin
        JavaVersionString := 'JAVA 17+ required' + #13#10 + 'No suitable version found.' + #13#10 + 'Please check it.';
    end;
  end;
  Result := JavaVersionString;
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
begin
  Log('InitializeSetup called');
  OutputFile := ExpandConstant('{tmp}\pisdk_version.txt');

  if not ExecAsOriginalUser('cmd.exe', '/c {#CusPrompt}x-pi.exe -pv >> "'+ OutputFile + '" 2>&1', ExpandConstant('{app}\plugins\pi'), SW_HIDE, ewWaitUntilTerminated, ResultCode) then
  begin
    PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK not found.';
  end
  else
  begin
    LoadStringsFromFile(OutputFile, FileContent);
    OutputText := FileContent[0];
    if ContainsSubstringIgnoreCase(OutputText, 'not found') then  begin
      PISDKVersionString := 'WARNING' + #13#10 + 'PI SDK not found.';
      end
    else begin
      PISDKVersionString := OutputText + #13#10 + 'PI SDK Found' + #13#10 + 'OK';
    end
  end;
  Result := PISDKVersionString;
end;

procedure ExtendFinishedPageControl(Control: TControl);
begin
  Control.Left := Control.Left - WizardForm.WizardBitmapImage2.Width;
  Control.Width := Control.Width + WizardForm.WizardBitmapImage2.Width;
end;

procedure UpdateFinishedPageInstallPath;
begin
  CustomFinishedLabel2.Caption := 'edit ' + InstallPath + '\cfg\{#CusPrompt}.cfg'
  + #13#10 + 'edit ' + InstallPath + '\cfg\{#CusPrompt}adapter.toml'
  + #13#10 + 'edit ' + InstallPath + '\cfg\{#CusPrompt}keeper.toml'
  + #13#10 + 'edit ' + InstallPath + '\cfg\{#CusPrompt}x.toml'
  + #13#10 + 'edit ' + InstallPath + '\cfg\explorer.toml'
  + #13#10 + 'sc.exe start {#CusPrompt}d'
  + #13#10 + 'sc.exe start {#CusPrompt}adapter'
  + #13#10 + 'sc.exe start {#CusPrompt}keeper'
  + #13#10 + 'sc.exe start {#CusPrompt}x'
  + #13#10 + 'sc.exe start {#CusPrompt}-explorer';
  CustomFinishedLabel3.Caption := 'To start all installed services, run ' + InstallPath + '\start-all.bat.' + #13#10
    + 'To access the CLI, run {#CusPrompt} -c "' + InstallPath + '\cfg".';
end;

procedure InitializeWizard;
var
  ComputerName: String;
  AfterID: Integer;
begin
  ExistingInstallDir := GetExistingInstallDir();
  AfterID := wpSelectTasks;
  AfterID := wpInstalling;
  JavaVersionString := GetJavaVersionDesc();
  OutputMsgCheckJava := CreateOutputMsgMemoPage(AfterID, 'Check Java for influxdb/opentsdb Connector', 'The InfluxDB/OpenTSDB connector depends on the Java environment.'
  + ' If you use this connector, please make sure to install the required version.', 'Java 17+ required', JavaVersionString);
  AfterID := OutputMsgCheckJava.ID;

  InputQueryPage := CreateInputQueryPage(AfterID, 'Config Page', '', 'Set publicly accessible IP address or domain name you want expose to.');
  ComputerName := GetComputerNameString();
  InputQueryPage.Add('&Default: ' + ComputerName, False);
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

  CustomFinishedLabel.Caption := 'Configuration files and service commands:';

  CustomFinishedLabel1 := TLabel.Create(WizardForm);
  CustomFinishedLabel1.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel1.Left := WizardForm.FinishedHeadingLabel.Left;
  CustomFinishedLabel1.Top := CustomFinishedLabel.Top + CustomFinishedLabel.Height;
  CustomFinishedLabel1.Width := WizardForm.FinishedHeadingLabel.Width div 2;
  CustomFinishedLabel1.Height := ScaleY(190);
  CustomFinishedLabel1.Caption := 'Configuration files:'
  + #13#10 + 'To configure {#CusName}:'
  + #13#10 + 'To configure {#CusPrompt}adapter:'
  + #13#10 + 'To configure {#CusPrompt}keeper:'
  + #13#10 + 'To configure {#CusPrompt}x:'
  + #13#10 + 'To configure {#CusPrompt}-explorer:'
  + #13#10 + ''
  + #13#10 + 'Service commands:'
  + #13#10 + 'To start {#CusPrompt}d:'
  + #13#10 + 'To start {#CusPrompt}adapter:'
  + #13#10 + 'To start {#CusPrompt}keeper:'
  + #13#10 + 'To start {#CusPrompt}x:'
  + #13#10 + 'To start {#CusPrompt}-explorer:';


  CustomFinishedLabel2 := TLabel.Create(WizardForm);
  CustomFinishedLabel2.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel2.Left := CustomFinishedLabel1.Left + CustomFinishedLabel1.Width;
  CustomFinishedLabel2.Top := CustomFinishedLabel.Top + CustomFinishedLabel.Height;
  CustomFinishedLabel2.Width := WizardForm.FinishedHeadingLabel.Width div 2;
  CustomFinishedLabel2.Height := ScaleY(190);

  CustomFinishedLabel3 := TLabel.Create(WizardForm);
  CustomFinishedLabel3.Parent := WizardForm.FinishedPage;
  CustomFinishedLabel3.Left := WizardForm.FinishedHeadingLabel.Left;
  CustomFinishedLabel3.Top := CustomFinishedLabel1.Top + CustomFinishedLabel1.Height + ScaleY(4);
  CustomFinishedLabel3.Width := WizardForm.FinishedHeadingLabel.Width;
  CustomFinishedLabel3.Height := ScaleY(32);
  CustomFinishedLabel3.AutoSize := False;
  CustomFinishedLabel3.WordWrap := True;
  UpdateFinishedPageInstallPath;

end;

procedure PrepareInstalledPaths;
begin
  ConfigureFirstInstallPaths;
  UpdateServiceWrapperPaths;
end;

procedure CurStepChanged(CurStep: TSetupStep);
var
    ResultCode: Integer;
begin
  if CurStep = ssPostInstall then
  begin
    RegisterOracleFQRuntime;
    UpdateFinishedPageInstallPath;
    // Call the ODBC configuration procedure after installation
    Exec('C:\Windows\SysWOW64\odbcconf.exe', ExpandConstant('/S /F {app}\{#CusPrompt}_odbc\x86\win_odbcinst.ini'), '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  end;
  if CurStep = ssDone then
  begin
    Exec('C:\Windows\System32\odbcconf.exe', ExpandConstant('/S /F {app}\{#CusPrompt}_odbc\x64\win_odbcinst.ini'), '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  end;
end;

procedure CurPageChanged(CurPageID: Integer);
var
  AfterID: Integer;
begin
  if (CurPageID = wpSelectDir) and (ExistingInstallDir <> '') then
  begin
    WizardForm.DirEdit.Text := ExistingInstallDir;
    WizardForm.DirEdit.Enabled := False;
    WizardForm.DirBrowseButton.Enabled := False;
  end;
  if CurPageID = OutputMsgCheckJava.ID then
    begin
      AfterID := OutputMsgCheckJava.ID;
      if JavaReady = False then  begin
        MsgBox(JavaVersionString, mbInformation, MB_OK);
        end;

      GetPISDKVersionDesc();
      OutputMsgCheckPISDK := CreateOutputMsgMemoPage(AfterID, 'Check PI SDK for PI Connector', 'The PI connector depends on the PI SDK.'
      + ' If you use this connector, please make sure to install it.', 'PI SDK required', PISDKVersionString);
      AfterID := OutputMsgCheckPISDK.ID;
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

procedure DeleteDirectory(const DirPath: string; const Recursive: Boolean; const Confirm: Boolean; const ErrorDialogs: Boolean);
begin
  if DirExists(ExpandConstant(DirPath)) then
    DelTree(ExpandConstant(DirPath), Recursive, Confirm, ErrorDialogs);
end;

function QueryConfirmation(const Caption, Description: String; var Value: String): Boolean;
var
  ConfirmationForm: TSetupForm;
  DescriptionLabel: TNewStaticText;
  ConfirmationEdit: TNewEdit;
  OkButton: TNewButton;
  CancelButton: TNewButton;
begin
  ConfirmationForm := CreateCustomForm;
  try
    ConfirmationForm.Caption := Caption;
    ConfirmationForm.ClientWidth := ScaleX(460);
    ConfirmationForm.ClientHeight := ScaleY(135);

    DescriptionLabel := TNewStaticText.Create(ConfirmationForm);
    DescriptionLabel.Parent := ConfirmationForm;
    DescriptionLabel.AutoSize := False;
    DescriptionLabel.WordWrap := True;
    DescriptionLabel.Caption := Description;
    DescriptionLabel.SetBounds(ScaleX(16), ScaleY(16), ConfirmationForm.ClientWidth - ScaleX(32), ScaleY(36));

    ConfirmationEdit := TNewEdit.Create(ConfirmationForm);
    ConfirmationEdit.Parent := ConfirmationForm;
    ConfirmationEdit.SetBounds(ScaleX(16), ScaleY(58), ConfirmationForm.ClientWidth - ScaleX(32), ScaleY(23));
    ConfirmationEdit.Text := Value;

    OkButton := TNewButton.Create(ConfirmationForm);
    OkButton.Parent := ConfirmationForm;
    OkButton.Caption := SetupMessage(msgButtonOK);
    OkButton.ModalResult := mrOk;
    OkButton.Default := True;
    OkButton.SetBounds(ConfirmationForm.ClientWidth - ScaleX(180), ScaleY(96), ScaleX(75), ScaleY(23));

    CancelButton := TNewButton.Create(ConfirmationForm);
    CancelButton.Parent := ConfirmationForm;
    CancelButton.Caption := SetupMessage(msgButtonCancel);
    CancelButton.ModalResult := mrCancel;
    CancelButton.Cancel := True;
    CancelButton.SetBounds(ConfirmationForm.ClientWidth - ScaleX(90), ScaleY(96), ScaleX(75), ScaleY(23));

    ConfirmationForm.ActiveControl := ConfirmationEdit;
    Result := ConfirmationForm.ShowModal = mrOk;
    if Result then
      Value := ConfirmationEdit.Text;
  finally
    ConfirmationForm.Free;
  end;
end;

procedure DeleteDirectoriesIfConfirmed;
var
  Confirmation: String;
begin
  SilentMode := IsSilentMode;
  if SilentMode then
  begin
    DeleteDirectory('{app}\cfg', True, True, True);
    DeleteDirectory('{app}\log', True, True, True);
    DeleteDirectory('{app}\data', True, True, True);
    exit;
  end;
  if MsgBox('Warning: deleting configuration, data, and log directories is irreversible. Continue?', mbConfirmation, MB_YESNO or MB_DEFBUTTON2) <> IDYES then
    exit;
  if (not QueryConfirmation('Confirm {#CusName} Data Deletion', 'To permanently delete configuration, data, and log directories, type the exact lowercase word "confirm" in the box below and click OK.', Confirmation)) or (Confirmation <> 'confirm') then
  begin
    MsgBox('Configuration, data, and log directories were preserved.', mbInformation, MB_OK);
    exit;
  end;
  DeleteDirectory('{app}\cfg', True, True, True);
  DeleteDirectory('{app}\log', True, True, True);
  DeleteDirectory('{app}\data', True, True, True);
end;

procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);
begin
  if CurUninstallStep = usUninstall then
  begin
    UnregisterOracleFQRuntime;
    RemovePath(ExpandConstant('{app}'));
  end;
  case CurUninstallStep of
    usPostUninstall:
      begin
        if FileExists(ExpandConstant('{app}\{#CusPrompt}d.exe')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\{#CusPrompt}d.exe'), 10);
          end;

        if FileExists(ExpandConstant('{app}\{#CusPrompt}x.exe')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\{#CusPrompt}x.exe'), 5);
          end;

        if FileExists(ExpandConstant('{app}\.{#CusPrompt}_history')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\.{#CusPrompt}_history'), 5);
          end;

        if FileExists(ExpandConstant('{app}\output.txt')) then
          begin
            DelayDeleteFile(ExpandConstant('{app}\output.txt'), 5);
          end;
        DeleteDirectoriesIfConfirmed;
        RemovePath(ExpandConstant('{app}'));
      end;
  end;
end;

function ToUpperCase(str: String): String;
begin
  Result := UpperCase(str);
end;

function DeleteOdbcDsnRegistry: Boolean;
var
  prefix: String;
begin
  prefix := ToUpperCase('{#CusPrompt}');
  RegDeleteKeyIncludingSubkeys(HKCU, 'SOFTWARE\ODBC\ODBC.INI\' + prefix + '_ODBC_DSN');
  RegDeleteKeyIncludingSubkeys(HKCU, 'SOFTWARE\ODBC\ODBC.INI\' + prefix + '_ODBC_WS_DSN')
  RegDeleteValue(HKCU, 'SOFTWARE\ODBC\ODBC.INI\ODBC Data Sources', prefix + '_ODBC_DSN');
  RegDeleteValue(HKCU, 'SOFTWARE\ODBC\ODBC.INI\ODBC Data Sources', prefix + '_ODBC_WS_DSN');

  Result := True;
end;

function DeleteOdbcDriverRegistry: Boolean;
var
  prefix: String;
begin
  // Delete 64-bit ODBC driver registry
  prefix := ToUpperCase('{#CusPrompt}');
  RegDeleteKeyIncludingSubkeys(HKLM64, 'SOFTWARE\ODBC\ODBCINST.INI\' + prefix + '_ODBC_DRIVER');
  RegDeleteValue(HKLM64, 'SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers', prefix + '_ODBC_DRIVER');

  // Delete 32-bit ODBC driver registry
  RegDeleteKeyIncludingSubkeys(HKLM64, 'SOFTWARE\Wow6432Node\ODBC\ODBCINST.INI\' + prefix + '_ODBC_DRIVER');
  RegDeleteValue(HKLM64, 'SOFTWARE\Wow6432Node\ODBC\ODBCINST.INI\ODBC Drivers', prefix + '_ODBC_DRIVER');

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

[UninstallDelete]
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
RunOnceId: "stop{#CusPrompt}keeper"; Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}keeper" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}keeper"; Filename: {sys}\sc.exe; Parameters: "delete {#CusPrompt}keeper" ; Flags: runhidden
RunOnceId: "stop{#CusPrompt}adapter"; Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}adapter" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}adapter"; Filename: {sys}\sc.exe; Parameters: "delete {#CusPrompt}adapter" ; Flags: runhidden
RunOnceId: "stop{#CusPrompt}x"; Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}x" ; Flags: runhidden
RunOnceId: "stop{#CusPrompt}-explorer"; Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}-explorer" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}x"; Filename: "{app}\\{#CusPrompt}x-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}x-agent"; Filename: "{app}\\{#CusPrompt}x-agent-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}-explorer"; Filename: "{app}\\{#CusPrompt}-explorer-srv.exe"; Parameters: "uninstall" ; Flags: runhidden
RunOnceId: "stop{#CusPrompt}d"; Filename: {sys}\sc.exe; Parameters: "stop {#CusPrompt}d" ; Flags: runhidden
RunOnceId: "del{#CusPrompt}d"; Filename: {sys}\sc.exe; Parameters: "delete {#CusPrompt}d" ; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}.exe"" /f"; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}d"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}d.exe"" /f"; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}adapter"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}adapter.exe"" /f"; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}keeper"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}keeper.exe"" /f"; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}x"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}x.exe"" /f"; Flags: runhidden
RunOnceId: "taskkill{#CusPrompt}-explorer"; Filename: "taskkill"; Parameters: "/im ""{#CusPrompt}-explorer.exe"" /f"; Flags: runhidden

RunOnceId: "uninstall"; Filename: "{uninstallexe}"; Parameters: "/SILENT"; Check: fileexists('{uninstallexe}')
RunOnceId: "removeopc1"; Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " /u ""{app}\plugins\opc\gbda_aut.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC
RunOnceId: "removeopc2"; Filename: "C:\Windows\SysWOW64\regsvr32.exe"; Parameters: " /u ""{app}\plugins\opc\gbhda_aw.dll"" /s"; Flags: RunHidden WaitUntilTerminated; Check: ShouldInstallOPC

[Tasks]
Name: "desktopicon";Description: "{cm:CreateDesktopIcon}"; GroupDescription:"{cm:AdditionalIcons}"; Flags: checkablealone

[Icons]
Name:"{group}\{#CusPrompt} Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}.exe" ; IconFilename: "{app}\include\{#MyAppIco}"
Name:"{group}\Open {#CusName} Directory"; Filename: "{app}\"
Name: "{group}\Uninstall {#MyAppName}"; Filename: "{uninstallexe}" ; IconFilename: "{app}\include\{#MyAppIco}"
Name:"{commondesktop}\{#CusPrompt} Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}.exe" ; Tasks: desktopicon; WorkingDir: "{app}" ; IconFilename: "{app}\include\{#MyAppIco}"


[Messages]
SelectDirLabel3=If the selected path does not end with {#CusName}, Setup creates a {#CusName} subdirectory there.
ConfirmUninstall=Do you really want to uninstall {#CusName} from your computer?%n%nPress [Y] to remove the application. Configuration, data, and log directories are preserved unless you explicitly confirm their deletion later;%nPress [N] to keep the software on your computer.
