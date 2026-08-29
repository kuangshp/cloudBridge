use crate::model::{AuthKind, ConflictChoice, ServerProfile, TransferJob};
use anyhow::{Context, Result, anyhow};
use ssh2::{FileStat, OpenFlags, OpenType, RenameFlags, Session, Sftp};
use std::{
    fs::{self, File},
    io::{Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::mpsc::{self, Sender, TryRecvError},
    time::Duration,
};

#[derive(Debug)]
pub enum WorkerEvent {
    Log(String),
    TransferStarted {
        path: String,
        total: u64,
    },
    TransferProgress {
        path: String,
        transferred: u64,
        total: u64,
    },
    TransferCompleted {
        path: String,
        total: u64,
    },
    TransferSkipped {
        path: String,
        total: u64,
    },
    Connected,
    ShellReady(Sender<String>),
    ShellOutput(String),
    ShellClosed,
    Conflict {
        source: String,
        target: String,
        reply: Sender<ConflictChoice>,
    },
    Finished(String),
    Error(String),
    RemoteListing {
        profile_id: i64,
        path: String,
        entries: Vec<RemoteTreeEntry>,
    },
    RemoteActionFinished {
        message: String,
        refresh_path: String,
    },
}

/// 启动持续的交互式 SSH PTY，并通过通道收发终端数据。
pub fn run_shell(profile: ServerProfile, secret: String, tx: Sender<WorkerEvent>) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            if let Ok(overview) = read_server_overview(&session) {
                let _ = tx.send(WorkerEvent::ShellOutput(overview));
            }
            let mut channel = session.channel_session()?;
            channel.request_pty("xterm-256color", None, Some((160, 48, 0, 0)))?;
            channel.exec("exec \"${SHELL:-/bin/sh}\" -i")?;
            session.set_blocking(false);

            let (input_tx, input_rx) = mpsc::channel::<String>();
            let _ = tx.send(WorkerEvent::ShellReady(input_tx));
            let mut buffer = [0_u8; 8192];

            loop {
                loop {
                    match input_rx.try_recv() {
                        Ok(input) => {
                            channel.write_all(input.as_bytes())?;
                            channel.flush()?;
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            let _ = channel.close();
                            return Ok(());
                        }
                    }
                }

                match channel.read(&mut buffer) {
                    Ok(0) if channel.eof() => break,
                    Ok(0) => {}
                    Ok(size) => {
                        let output = String::from_utf8_lossy(&buffer[..size]).into_owned();
                        let _ = tx.send(WorkerEvent::ShellOutput(output));
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error.into()),
                }

                if channel.eof() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(16));
            }
            let _ = channel.wait_close();
            Ok(())
        })();

        if let Err(error) = result {
            let _ = tx.send(WorkerEvent::Error(format!("终端会话失败：{error:#}")));
        }
        let _ = tx.send(WorkerEvent::ShellClosed);
    });
}

fn read_server_overview(session: &Session) -> Result<String> {
    const COMMAND: &str = r#"
        . /etc/os-release 2>/dev/null || true
        os_name=${PRETTY_NAME:-未知}
        kernel=$(uname -sr 2>/dev/null)
        architecture=$(uname -m 2>/dev/null)
        host_name=$(hostname 2>/dev/null)
        cpu_model=$(awk -F: '/model name|Hardware|Processor/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null)
        cpu_cores=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null)
        memory=$(free -h 2>/dev/null | awk 'NR==2 {print $3 " / " $2}')
        disk=$(df -hP / 2>/dev/null | awk 'NR==2 {print $3 " / " $2 " (" $5 ")"}')
        ip_address=$(hostname -I 2>/dev/null | awk '{$1=$1; print}')
        running=$(awk '{days=int($1/86400); hours=int(($1%86400)/3600); minutes=int(($1%3600)/60); printf "%d天 %d小时 %d分钟", days, hours, minutes}' /proc/uptime 2>/dev/null)
        printf '操作系统：%s\n' "$os_name"
        printf '主机名称：%s\n' "$host_name"
        printf '内核版本：%s\n' "$kernel"
        printf '系统架构：%s\n' "$architecture"
        printf '处理器：%s\n' "${cpu_model:-未知}"
        printf 'CPU 核心：%s\n' "${cpu_cores:-未知}"
        printf '内存使用：%s\n' "${memory:-未知}"
        printf '根盘使用：%s\n' "${disk:-未知}"
        printf 'IP 地址：%s\n' "${ip_address:-未知}"
        printf '运行时间：%s\n' "${running:-未知}"
    "#;

    let mut channel = session.channel_session()?;
    channel.exec(COMMAND)?;
    let mut output = String::new();
    channel.read_to_string(&mut output)?;
    channel.wait_close()?;
    Ok(format!(
        "\u{1b}[1;32m── 服务器欢迎信息 ──\u{1b}[0m\n{}\n\n",
        output.trim()
    ))
}

#[derive(Clone, Debug)]
pub struct RemoteEntry {
    pub name: String,
    pub path: String,
    pub is_dir: bool,
    pub size: u64,
    pub permissions: u32,
}

#[derive(Clone, Debug)]
pub struct RemoteTreeEntry {
    pub entry: RemoteEntry,
    pub depth: usize,
    pub expanded: bool,
    pub current: bool,
}

pub fn connect(profile: &ServerProfile, secret: &str) -> Result<Session> {
    let tcp = TcpStream::connect_timeout(
        &format!("{}:{}", profile.host, profile.port).parse()?,
        Duration::from_secs(12),
    )
    .with_context(|| format!("无法连接 {}:{}", profile.host, profile.port))?;
    tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
    let mut session = Session::new()?;
    session.set_tcp_stream(tcp);
    session.handshake().context("SSH 握手失败")?;
    match profile.auth_kind {
        AuthKind::Password => session.userauth_password(&profile.username, secret)?,
        AuthKind::PrivateKey => session.userauth_pubkey_file(
            &profile.username,
            None,
            Path::new(&profile.key_path),
            if secret.is_empty() {
                None
            } else {
                Some(secret)
            },
        )?,
    }
    if !session.authenticated() {
        return Err(anyhow!("认证失败"));
    }
    Ok(session)
}

pub fn run_command(
    profile: ServerProfile,
    secret: String,
    command: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<String> {
            let session = connect(&profile, &secret)?;
            let _ = tx.send(WorkerEvent::Connected);
            let mut channel = session.channel_session()?;
            channel.exec(&command)?;
            let mut stdout = String::new();
            channel.read_to_string(&mut stdout)?;
            let mut stderr = String::new();
            channel.stderr().read_to_string(&mut stderr)?;
            channel.wait_close()?;
            if !stderr.is_empty() {
                stdout.push_str(&stderr);
            }
            Ok(stdout)
        })();
        match result {
            Ok(output) => {
                let _ = tx.send(WorkerEvent::Finished(output));
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("{error:#}")));
            }
        }
    });
}

pub fn run_transfer(
    profile: ServerProfile,
    secret: String,
    job: TransferJob,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<String> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            let mut policy: Option<bool> = None;
            match job {
                TransferJob::Upload {
                    sources,
                    remote_dir,
                } => {
                    ensure_remote_dir(&sftp, Path::new(&remote_dir))?;
                    for source in sources {
                        let name = source.file_name().ok_or_else(|| anyhow!("无效本地路径"))?;
                        upload_path(
                            &sftp,
                            &source,
                            &Path::new(&remote_dir).join(name),
                            &tx,
                            &mut policy,
                        )?;
                    }
                }
                TransferJob::Download {
                    remote_path,
                    local_dir,
                } => {
                    fs::create_dir_all(&local_dir)?;
                    let name = Path::new(&remote_path)
                        .file_name()
                        .ok_or_else(|| anyhow!("无效远程路径"))?;
                    download_path(
                        &sftp,
                        Path::new(&remote_path),
                        &local_dir.join(name),
                        &tx,
                        &mut policy,
                    )?;
                }
            }
            Ok("文件传输完成".to_owned())
        })();
        match result {
            Ok(message) => {
                let _ = tx.send(WorkerEvent::Finished(message));
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("{error:#}")));
            }
        }
    });
}

pub fn run_list_remote(
    profile: ServerProfile,
    secret: String,
    requested_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let profile_id = profile.id;
        let result = (|| -> Result<(String, Vec<RemoteTreeEntry>)> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            let requested = if requested_path.trim().is_empty() {
                Path::new(".")
            } else {
                Path::new(&requested_path)
            };
            let actual = sftp.realpath(requested)?;
            let ancestors = remote_ancestors(&actual);
            let mut entries = Vec::new();
            append_remote_tree(&sftp, &ancestors, 0, &actual, &mut entries)?;
            Ok((actual.display().to_string(), entries))
        })();
        match result {
            Ok((path, entries)) => {
                let _ = tx.send(WorkerEvent::RemoteListing {
                    profile_id,
                    path,
                    entries,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("读取远程目录失败：{error:#}")));
            }
        }
    });
}

pub fn run_remote_rename(
    profile: ServerProfile,
    secret: String,
    source_path: String,
    target_path: String,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            sftp.rename(Path::new(&source_path), Path::new(&target_path), None)
                .with_context(|| format!("无法重命名 {source_path}"))?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("已重命名为 {target_path}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("重命名失败：{error:#}")));
            }
        }
    });
}

pub fn run_remote_archive(
    profile: ServerProfile,
    secret: String,
    source_path: String,
    archive_path: String,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let source = Path::new(&source_path);
            let parent = source.parent().unwrap_or_else(|| Path::new("."));
            let name = source
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| anyhow!("无效远程路径"))?;
            let command = format!(
                "tar -czf {} -C {} -- {}",
                shell_quote(&archive_path),
                shell_quote(&parent.display().to_string()),
                shell_quote(name),
            );
            let session = connect(&profile, &secret)?;
            let mut channel = session.channel_session()?;
            channel.exec(&command)?;
            let mut stderr = String::new();
            channel.stderr().read_to_string(&mut stderr)?;
            channel.wait_close()?;
            let exit_status = channel.exit_status()?;
            if exit_status != 0 {
                return Err(anyhow!(if stderr.trim().is_empty() {
                    format!("tar 退出状态：{exit_status}")
                } else {
                    stderr.trim().to_owned()
                }));
            }
            Ok(())
        })();
        match result {
            Ok(()) => {
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("压缩包已创建：{archive_path}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("压缩失败：{error:#}")));
            }
        }
    });
}

pub fn run_remote_chmod(
    profile: ServerProfile,
    secret: String,
    target_path: String,
    permissions: u32,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            sftp.setstat(
                Path::new(&target_path),
                FileStat {
                    size: None,
                    uid: None,
                    gid: None,
                    perm: Some(permissions),
                    atime: None,
                    mtime: None,
                },
            )
            .with_context(|| format!("无法修改 {target_path} 的权限"))?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("权限已修改为 {permissions:o}：{target_path}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("修改权限失败：{error:#}")));
            }
        }
    });
}

pub fn run_remote_create(
    profile: ServerProfile,
    secret: String,
    target_path: String,
    is_dir: bool,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            if sftp.stat(Path::new(&target_path)).is_ok() {
                return Err(anyhow!("同名项目已存在：{target_path}"));
            }
            if is_dir {
                sftp.mkdir(Path::new(&target_path), 0o755)
                    .with_context(|| format!("无法创建文件夹 {target_path}"))?;
            } else {
                let file = sftp
                    .open_mode(
                        Path::new(&target_path),
                        OpenFlags::WRITE | OpenFlags::EXCLUSIVE,
                        0o644,
                        OpenType::File,
                    )
                    .with_context(|| format!("无法创建文件 {target_path}"))?;
                drop(file);
            }
            Ok(())
        })();
        match result {
            Ok(()) => {
                let kind = if is_dir { "文件夹" } else { "文件" };
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("已创建{kind}：{target_path}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("创建失败：{error:#}")));
            }
        }
    });
}

pub fn run_remote_delete(
    profile: ServerProfile,
    secret: String,
    target_path: String,
    is_dir: bool,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            let sftp = session.sftp()?;
            delete_remote_path(&sftp, Path::new(&target_path), is_dir)
                .with_context(|| format!("无法删除 {target_path}"))
        })();
        match result {
            Ok(()) => {
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("已删除：{target_path}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("删除失败：{error:#}")));
            }
        }
    });
}

fn delete_remote_path(sftp: &Sftp, path: &Path, is_dir: bool) -> Result<()> {
    if !is_dir {
        sftp.unlink(path)?;
        return Ok(());
    }

    for (child_path, stat) in sftp.readdir(path)? {
        let name = child_path.file_name().and_then(|name| name.to_str());
        if matches!(name, Some(".") | Some("..")) {
            continue;
        }
        delete_remote_path(sftp, &child_path, is_remote_dir(&stat))?;
    }
    sftp.rmdir(path)?;
    Ok(())
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn remote_ancestors(path: &Path) -> Vec<PathBuf> {
    let mut ancestors = vec![PathBuf::from("/")];
    let mut current = PathBuf::from("/");
    for component in path.components() {
        if let std::path::Component::Normal(name) = component {
            current.push(name);
            ancestors.push(current.clone());
        }
    }
    ancestors
}

fn append_remote_tree(
    sftp: &Sftp,
    ancestors: &[PathBuf],
    index: usize,
    selected: &Path,
    output: &mut Vec<RemoteTreeEntry>,
) -> Result<()> {
    let directory = &ancestors[index];
    let next_ancestor = ancestors.get(index + 1);
    for entry in list_remote_entries(sftp, directory)? {
        let entry_path = Path::new(&entry.path);
        let on_selected_path = next_ancestor.is_some_and(|next| entry_path == next);
        let current = entry_path == selected;
        let expanded = entry.is_dir && (on_selected_path || current);
        output.push(RemoteTreeEntry {
            entry: entry.clone(),
            depth: index,
            expanded,
            current,
        });
        if on_selected_path {
            append_remote_tree(sftp, ancestors, index + 1, selected, output)?;
        } else if current && entry.is_dir {
            for child in list_remote_entries(sftp, entry_path)? {
                output.push(RemoteTreeEntry {
                    entry: child,
                    depth: index + 1,
                    expanded: false,
                    current: false,
                });
            }
        }
    }
    Ok(())
}

fn list_remote_entries(sftp: &Sftp, directory: &Path) -> Result<Vec<RemoteEntry>> {
    let mut entries = Vec::new();
    for (path, stat) in sftp.readdir(directory)? {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == "." || name == ".." {
            continue;
        }
        entries.push(RemoteEntry {
            name: name.to_owned(),
            path: path.display().to_string(),
            is_dir: is_remote_dir(&stat),
            size: stat.size.unwrap_or_default(),
            permissions: stat.perm.unwrap_or_default() & 0o777,
        });
    }
    entries.sort_by(|left, right| {
        right
            .is_dir
            .cmp(&left.is_dir)
            .then_with(|| left.name.to_lowercase().cmp(&right.name.to_lowercase()))
    });
    Ok(entries)
}

fn decide(
    source: &str,
    target: &str,
    tx: &Sender<WorkerEvent>,
    policy: &mut Option<bool>,
) -> Result<bool> {
    if let Some(value) = policy {
        return Ok(*value);
    }
    let (reply_tx, reply_rx) = std::sync::mpsc::channel();
    tx.send(WorkerEvent::Conflict {
        source: source.into(),
        target: target.into(),
        reply: reply_tx,
    })?;
    match reply_rx.recv()? {
        ConflictChoice::Overwrite => Ok(true),
        ConflictChoice::Skip => Ok(false),
        ConflictChoice::OverwriteAll => {
            *policy = Some(true);
            Ok(true)
        }
        ConflictChoice::SkipAll => {
            *policy = Some(false);
            Ok(false)
        }
        ConflictChoice::Cancel => Err(anyhow!("用户取消传输")),
    }
}

fn remote_exists(sftp: &Sftp, path: &Path) -> bool {
    sftp.stat(path).is_ok()
}

fn ensure_remote_dir(sftp: &Sftp, path: &Path) -> Result<()> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component);
        if !remote_exists(sftp, &current) {
            sftp.mkdir(&current, 0o755)?;
        }
    }
    Ok(())
}

fn is_remote_dir(stat: &FileStat) -> bool {
    stat.perm.map(|p| p & 0o170000 == 0o040000).unwrap_or(false)
}

fn upload_path(
    sftp: &Sftp,
    local: &Path,
    remote: &Path,
    tx: &Sender<WorkerEvent>,
    policy: &mut Option<bool>,
) -> Result<()> {
    if local.is_dir() {
        ensure_remote_dir(sftp, remote)?;
        for entry in fs::read_dir(local)? {
            let entry = entry?;
            upload_path(
                sftp,
                &entry.path(),
                &remote.join(entry.file_name()),
                tx,
                policy,
            )?;
        }
        return Ok(());
    }
    let total = local.metadata()?.len();
    let display_path = remote.display().to_string();
    if remote_exists(sftp, remote)
        && !decide(
            &local.display().to_string(),
            &remote.display().to_string(),
            tx,
            policy,
        )?
    {
        let _ = tx.send(WorkerEvent::TransferSkipped {
            path: display_path,
            total,
        });
        return Ok(());
    }
    let temp = PathBuf::from(format!(
        "{}.rustssh-upload-{}",
        remote.display(),
        std::process::id()
    ));
    let mut source = File::open(local)?;
    let mut target = sftp.open_mode(
        &temp,
        OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE,
        0o644,
        OpenType::File,
    )?;
    let _ = tx.send(WorkerEvent::TransferStarted {
        path: display_path.clone(),
        total,
    });
    copy_with_progress(&mut source, &mut target, &display_path, total, tx)?;
    target.flush()?;
    drop(target);
    replace_remote_file(sftp, &temp, remote)?;
    let _ = tx.send(WorkerEvent::TransferCompleted {
        path: display_path,
        total,
    });
    let _ = tx.send(WorkerEvent::Log(format!("已上传 {}", remote.display())));
    Ok(())
}

fn download_path(
    sftp: &Sftp,
    remote: &Path,
    local: &Path,
    tx: &Sender<WorkerEvent>,
    policy: &mut Option<bool>,
) -> Result<()> {
    let stat = sftp.stat(remote)?;
    if is_remote_dir(&stat) {
        fs::create_dir_all(local)?;
        for (child, _) in sftp.readdir(remote)? {
            if let Some(name) = child.file_name() {
                download_path(sftp, &child, &local.join(name), tx, policy)?;
            }
        }
        return Ok(());
    }
    let total = stat.size.unwrap_or(0);
    let display_path = remote.display().to_string();
    if local.exists()
        && !decide(
            &remote.display().to_string(),
            &local.display().to_string(),
            tx,
            policy,
        )?
    {
        let _ = tx.send(WorkerEvent::TransferSkipped {
            path: display_path,
            total,
        });
        return Ok(());
    }
    if let Some(parent) = local.parent() {
        fs::create_dir_all(parent)?;
    }
    let temp = local.with_extension("rustssh-download");
    let mut source = sftp.open(remote)?;
    let mut target = File::create(&temp)?;
    let _ = tx.send(WorkerEvent::TransferStarted {
        path: display_path.clone(),
        total,
    });
    copy_with_progress(&mut source, &mut target, &display_path, total, tx)?;
    target.flush()?;
    fs::rename(temp, local)?;
    let _ = tx.send(WorkerEvent::TransferCompleted {
        path: display_path,
        total,
    });
    let _ = tx.send(WorkerEvent::Log(format!("已下载 {}", local.display())));
    Ok(())
}

fn replace_remote_file(sftp: &Sftp, temp: &Path, remote: &Path) -> Result<()> {
    let preferred = RenameFlags::OVERWRITE | RenameFlags::ATOMIC | RenameFlags::NATIVE;
    if sftp.rename(temp, remote, Some(preferred)).is_ok() {
        return Ok(());
    }

    // Some SFTP servers reject ATOMIC but support native overwrite.
    let native_overwrite = RenameFlags::OVERWRITE | RenameFlags::NATIVE;
    if sftp.rename(temp, remote, Some(native_overwrite)).is_ok() {
        return Ok(());
    }
    if sftp
        .rename(temp, remote, Some(RenameFlags::OVERWRITE))
        .is_ok()
    {
        return Ok(());
    }

    // A plain rename works when the destination disappeared between checks.
    if sftp
        .rename(temp, remote, Some(RenameFlags::empty()))
        .is_ok()
    {
        return Ok(());
    }

    // Compatibility fallback for SFTP v3 servers that cannot overwrite on rename:
    // preserve the original as a backup, install the completed temp file, then clean up.
    let backup = unused_remote_backup_path(sftp, remote);
    sftp.rename(remote, &backup, Some(RenameFlags::empty()))
        .with_context(|| format!("服务器不支持直接覆盖，且无法备份 {}", remote.display()))?;

    match sftp.rename(temp, remote, Some(RenameFlags::empty())) {
        Ok(()) => {
            let _ = sftp.unlink(&backup);
            Ok(())
        }
        Err(install_error) => {
            let restore_result = sftp.rename(&backup, remote, Some(RenameFlags::empty()));
            let _ = sftp.unlink(temp);
            if let Err(restore_error) = restore_result {
                Err(anyhow!(
                    "覆盖 {} 失败：{install_error}；恢复原文件也失败：{restore_error}；备份保留在 {}",
                    remote.display(),
                    backup.display()
                ))
            } else {
                Err(anyhow!(
                    "覆盖 {} 失败：{install_error}；原文件已恢复",
                    remote.display()
                ))
            }
        }
    }
}

fn unused_remote_backup_path(sftp: &Sftp, remote: &Path) -> PathBuf {
    let base = format!("{}.rustssh-backup-{}", remote.display(), std::process::id());
    for suffix in 0..100_u16 {
        let candidate = if suffix == 0 {
            PathBuf::from(&base)
        } else {
            PathBuf::from(format!("{base}-{suffix}"))
        };
        if !remote_exists(sftp, &candidate) {
            return candidate;
        }
    }
    PathBuf::from(format!("{base}-overflow"))
}

fn copy_with_progress(
    source: &mut impl Read,
    target: &mut impl Write,
    path: &str,
    total: u64,
    tx: &Sender<WorkerEvent>,
) -> Result<()> {
    let mut buffer = [0_u8; 64 * 1024];
    let mut transferred = 0_u64;
    let mut last_reported = 0_u64;
    loop {
        let size = source.read(&mut buffer)?;
        if size == 0 {
            break;
        }
        target.write_all(&buffer[..size])?;
        transferred += size as u64;
        if transferred == total || transferred.saturating_sub(last_reported) >= 256 * 1024 {
            let _ = tx.send(WorkerEvent::TransferProgress {
                path: path.to_owned(),
                transferred,
                total,
            });
            last_reported = transferred;
        }
    }
    if transferred != last_reported {
        let _ = tx.send(WorkerEvent::TransferProgress {
            path: path.to_owned(),
            transferred,
            total,
        });
    }
    Ok(())
}
