# 云桥

面向 Windows 与 macOS 的 Rust 原生 SSH/SFTP 桌面客户端。

## 下载安装

请前往 [GitHub Releases](https://github.com/kuangshp/cloudBridge/releases) 下载适合当前电脑的版本：

- `CloudBridge-Windows-x64-Setup.exe`：Windows 10/11 64 位安装版。
- `CloudBridge-Windows-x64-portable.zip`：Windows 10/11 64 位免安装版。
- `CloudBridge-macOS-Apple-Silicon.dmg`：Apple 芯片（M1/M2/M3/M4）Mac。
- `CloudBridge-macOS-Intel.dmg`：Intel 芯片 Mac。

macOS 安装包当前使用临时签名。首次启动如被系统拦截，请在 Finder 中右键“云桥”并选择“打开”。

## 功能

- SQLite 保存服务器名称、地址、端口、用户名、认证类型、PEM 路径和登录凭据。
- 密码与私钥口令保存在本机应用数据库中，不调用 macOS 钥匙串。
- 支持密码登录和 PEM/OpenSSH 私钥登录。
- 持续交互式 SSH 终端，支持直接输入命令、命令历史以及 Ctrl+C/Ctrl+D/Ctrl+L。
- 可累计选择多个文件和文件夹后一起递归上传。
- 支持远程文件或文件夹递归下载。
- 文件冲突支持覆盖此项、跳过此项、全部覆盖、全部跳过和取消。
- 上传使用临时文件，完成后原子替换，避免半文件覆盖目标。

## 本地开发

```bash
cargo run
```

## 构建 macOS 应用

```bash
cargo install cargo-bundle --locked
cargo bundle --release --format osx
```

应用包位于 `target/release/bundle/osx/云桥.app`。

## 自动发布

推送 `v*` 格式的 Git 标签会运行 GitHub Actions，同时构建 Windows x64、macOS Apple Silicon 和 macOS Intel 版本，并自动创建 GitHub Release。

## 数据位置

- SQLite：使用当前系统的应用数据目录，例如 macOS 的 `~/Library/Application Support/RustSSHStudio/servers.db`
- 密码/口令：随连接配置保存在本机 SQLite 数据库
