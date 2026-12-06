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

#define MyAppName "TDengine"
#define MyAppPublisher "taosdata"
#define MyAppURL "http://www.taosdata.com/"
#define MyAppBeforeInstallTxt "..\..\..\community\packaging\tools\windows_before_install.txt"
;#define MyAppIco "oemdefine.ico"
;#define MyAppInstallDir "C:\TDengine"
#define MyAppOutputDir "./"
#define MyAppSourceDir "C:\TDengine"
;#define MyAppAllFile "\*"
#define MyAppCfgName "\cfg\*"
#define MyAppDriverName "\driver\*"
#define MyAppConnectorName "\connector\*"
#define MyAppExamplesName "\examples\*"
#define MyAppIncludeName "\include\*"
#define MyAppExeName "\*.exe"
#define MyAppTaosExeName "\client.bat"
;#define MyAppTaosdemoExeName "\taosBenchmark.exe"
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
AppPublisher={#CusName}
AppPublisherURL={#MyAppURL}
AppSupportURL={#MyAppURL}
AppUpdatesURL={#MyAppURL}
DefaultDirName={#MyAppInstallDir}
DefaultGroupName={#CusName}
DisableProgramGroupPage=yes
InfoBeforeFile={#MyAppBeforeInstallTxt}
OutputDir={#MyAppOutputDir}
OutputBaseFilename={#MyAppInstallName}
SetupIconFile={#MyAppIco}
UninstallDisplayIcon={app}\include\{#ExtractFileName(MyAppIco)}
Compression=lzma
SolidCompression=yes
DisableDirPage=no
UsePreviousAppDir=yes
Uninstallable=yes

[Languages]
Name: "chinesesimp"; MessagesFile: "compiler:Default.isl"
;Name: "english"; MessagesFile: "compiler:Languages\English.isl"

[Files]
#include "vc_redist_files.issinc"
;Source: {#MyAppSourceDir}{#MyAppAllFile}; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: client.bat; DestDir: "{app}\include"; Flags: igNoreversion;
;Source: taosdemo.png; DestDir: "{app}\include"; Flags: igNoreversion;
;Source: taosShell.png; DestDir: "{app}\include"; Flags: igNoreversion;
Source: {#MyAppIco}; DestDir: "{app}\include"; Flags: igNoreversion;
Source: {#MyAppSourceDir}{#MyAppDLLName}; DestDir: "{win}\System32"; Excludes: "mimalloc*.dll"; Flags: igNoreversion recursesubdirs createallsubdirs 64bit;Check:IsWin64;
Source: {#MyAppSourceDir}\mimalloc*.dll; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\mimalloc-LICENSE.txt; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}\set_taos_malloc.ps1; DestDir: "{app}"; Flags: ignoreversion skipifsourcedoesntexist
Source: {#MyAppSourceDir}{#MyAppCfgName}; DestDir: "{app}\cfg"; Flags: igNoreversion recursesubdirs createallsubdirs onlyifdoesntexist uninsneveruninstall
Source: {#MyAppSourceDir}{#MyAppDriverName}; DestDir: "{app}\driver"; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}{#MyAppConnectorName}; DestDir: "{app}\connector"; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}{#MyAppExamplesName}; DestDir: "{app}\examples"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppIncludeName}; DestDir: "{app}\include"; Excludes: "taos.bat"; Flags: igNoreversion recursesubdirs createallsubdirs
Source: {#MyAppSourceDir}{#MyAppExeName}; DestDir: "{app}"; Excludes: {#MyAppExcludeSource}; Flags: igNoreversion recursesubdirs createallsubdirs
;Source: {#MyAppSourceDir}{#MyAppTaosdemoExeName}; DestDir: "{app}"; Flags: igNoreversion recursesubdirs createallsubdirs

[run]
[Registry]
Root: HKLM; Subkey: "SYSTEM\CurrentControlSet\Control\Session Manager\Environment"; \
    ValueType: expandsz; ValueName: "Path"; ValueData: "{olddata};{app}"; \
    Check: NeedsAddPath(ExpandConstant('{app}'))

[Code]
#include "vc_redist_code.issinc"

function InitializeSetup(): Boolean;
begin
  Result := EnsureVCRuntime();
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
  ExistingInstallDir: String;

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
  if CompareText(ExtractFileName(InstallDir), '{#CusName}') = 0 then
    Result := InstallDir
  else
    Result := AddBackslash(InstallDir) + '{#CusName}';
end;

procedure NormalizeInstallDirectory;
begin
  if WizardForm.DirEdit.Text <> '' then
    WizardForm.DirEdit.Text := NormalizeInstallDir(WizardForm.DirEdit.Text);
end;

function NextButtonClick(CurPageID: Integer): Boolean;
begin
  if CurPageID = wpSelectDir then
    NormalizeInstallDirectory;
  Result := True;
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  NormalizeInstallDirectory;
  if (ExistingInstallDir <> '') and (CompareText(WizardDirValue(), ExistingInstallDir) <> 0) then
  begin
    Result := 'An existing {#CusName} installation was found at ' + ExistingInstallDir + '.' + #13#10 + #13#10 + 'To prevent PATH and configuration conflicts, this upgrade must use the existing installation directory.';
    exit;
  end;
  if ExistingInstallDir <> '' then WizardForm.DirEdit.Text := ExistingInstallDir;
  Result := '';
end;

procedure InitializeWizard;
begin
  ExistingInstallDir := GetExistingInstallDir();
end;

procedure CurPageChanged(CurPageID: Integer);
begin
  if (CurPageID = wpSelectDir) and (ExistingInstallDir <> '') then
  begin
    WizardForm.DirEdit.Text := ExistingInstallDir;
    WizardForm.DirEdit.Enabled := False;
    WizardForm.DirBrowseButton.Enabled := False;
  end;
end;

procedure CurStepChanged(CurStep: TSetupStep);
var
MyPromtName: string;
begin
if CurStep = ssDone then
begin
MyPromtName := '{#CusPrompt}';
if FileExists(ExpandConstant('{app}\taosd.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + 'd.exe');
RenameFile(ExpandConstant('{app}\taosd.exe'), ExpandConstant('{app}\') + MyPromtName + 'd.exe');
if FileExists(ExpandConstant('{app}\taos.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + '.exe');
RenameFile(ExpandConstant('{app}\taos.exe'), ExpandConstant('{app}\') + MyPromtName + '.exe');
if FileExists(ExpandConstant('{app}\taosBenchmark.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + 'Benchmark.exe');
RenameFile(ExpandConstant('{app}\taosBenchmark.exe'), ExpandConstant('{app}\') + MyPromtName + 'Benchmark.exe');
if FileExists(ExpandConstant('{app}\taosdump.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + 'dump.exe');
RenameFile(ExpandConstant('{app}\taosdump.exe'), ExpandConstant('{app}\') + MyPromtName + 'dump.exe');
if FileExists(ExpandConstant('{app}\taosadapter.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + 'adapter.exe');
RenameFile(ExpandConstant('{app}\taosadapter.exe'), ExpandConstant('{app}\') + MyPromtName + 'adapter.exe');
if FileExists(ExpandConstant('{app}\taos-explorer.exe')) then
DeleteFile(ExpandConstant('{app}\') + MyPromtName + '-explorer.exe');
RenameFile(ExpandConstant('{app}\taos-explorer.exe'), ExpandConstant('{app}\') + MyPromtName + '-explorer.exe');

if FileExists(ExpandConstant('{app}\cfg\taos.cfg')) then
DeleteFile(ExpandConstant('{app}\cfg\') + MyPromtName + '.cfg');
RenameFile(ExpandConstant('{app}\cfg\taos.cfg'), ExpandConstant('{app}\cfg\') + MyPromtName + '.cfg');

if FileExists(ExpandConstant('{app}\cfg\taosadapter.toml')) then
DeleteFile(ExpandConstant('{app}\cfg\') + MyPromtName + 'adapter.toml');
DeleteFile(ExpandConstant('{app}\cfg\taosadapter.toml'));

if FileExists(ExpandConstant('{app}\cfg\taoskeeper.toml')) then
DeleteFile(ExpandConstant('{app}\cfg\') + MyPromtName + 'keepter.toml');
DeleteFile(ExpandConstant('{app}\cfg\taoskeeper.toml'));

end;
end;

procedure DeinitializeUninstall();
begin
  RemovePath(ExpandConstant('{app}'));
end;

[UninstallDelete]
Name: {app}\*.exe; Type: files
Name: {app}\driver; Type: filesandordirs
Name: {app}\connector; Type: filesandordirs
Name: {app}\examples; Type: filesandordirs
Name: {app}\include; Type: filesandordirs

[Tasks]
Name: "desktopicon";Description: "{cm:CreateDesktopIcon}"; GroupDescription:"{cm:AdditionalIcons}"; Flags: checkablealone

[Icons]
Name:"{group}\{#CusPrompt} Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}.exe" ; IconFilename: "{app}\include\{#ExtractFileName(MyAppIco)}"
Name:"{group}\Open {#CusName} Directory"; Filename: "{app}\"
Name:"{group}\{#CusPrompt}Benchmark"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}Benchmark.exe" ; IconFilename: "{app}\include\{#ExtractFileName(MyAppIco)}"
Name:"{group}\{#CusPrompt}dump"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}dump.exe" ; IconFilename: "{app}\include\{#ExtractFileName(MyAppIco)}"
Name:"{group}\{cm:UninstallProgram,{#CusName}}"; Filename: "{uninstallexe}" ; IconFilename: "{app}\include\{#ExtractFileName(MyAppIco)}"
Name:"{commondesktop}\{#CusPrompt} Shell"; Filename: "{app}\include\{#MyAppTaosExeName}" ; Parameters: "{#CusPrompt}.exe" ; Tasks: desktopicon; WorkingDir: "{app}" ; IconFilename: "{app}\include\{#ExtractFileName(MyAppIco)}"


[Messages]
SelectDirLabel3=If the selected path does not end with {#CusName}, Setup creates a {#CusName} subdirectory there.
ConfirmUninstall=Do you really want to uninstall {#CusName} from your computer?%n%nPress [Y] to completely delete %1 and all its components;%nPress [N] to keep the software on your computer.
