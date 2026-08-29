#define AppName "云桥"
#define AppPublisher "kuangshp"
#define AppURL "https://github.com/kuangshp/cloudBridge"
#define AppVersion "0.1.0"

#ifndef SourceExe
  #define SourceExe "..\..\target\release\rust-ssh-studio.exe"
#endif
#ifndef OutputDir
  #define OutputDir "..\..\target\release"
#endif

[Setup]
AppId={{B274C63C-46B8-4D74-8665-E652754C8778}
AppName={#AppName}
AppVersion={#AppVersion}
AppPublisher={#AppPublisher}
AppPublisherURL={#AppURL}
AppSupportURL={#AppURL}/issues
DefaultDirName={autopf}\CloudBridge
DefaultGroupName={#AppName}
DisableProgramGroupPage=yes
OutputDir={#OutputDir}
OutputBaseFilename=CloudBridge-Windows-x64-Setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
PrivilegesRequired=lowest
UninstallDisplayIcon={app}\CloudBridge.exe

[Languages]
Name: "chinesesimplified"; MessagesFile: "compiler:Languages\ChineseSimplified.isl"
Name: "english"; MessagesFile: "compiler:Default.isl"

[Files]
Source: "{#SourceExe}"; DestDir: "{app}"; DestName: "CloudBridge.exe"; Flags: ignoreversion

[Icons]
Name: "{autoprograms}\{#AppName}"; Filename: "{app}\CloudBridge.exe"
Name: "{autodesktop}\{#AppName}"; Filename: "{app}\CloudBridge.exe"; Tasks: desktopicon

[Tasks]
Name: "desktopicon"; Description: "创建桌面快捷方式"; GroupDescription: "附加快捷方式："

[Run]
Filename: "{app}\CloudBridge.exe"; Description: "启动 {#AppName}"; Flags: nowait postinstall skipifsilent

