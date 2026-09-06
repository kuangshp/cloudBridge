use crate::model::{AuthKind, ConflictChoice, ServerProfile, TransferJob};
use anyhow::{Context, Result, anyhow};
use ssh2::{ErrorCode, FileStat, OpenFlags, OpenType, RenameFlags, Session, Sftp};
use std::{
    collections::{HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        mpsc::{self, Sender, TryRecvError},
    },
    time::Duration,
};

#[derive(Debug)]
pub enum ShellInput {
    Text(String),
    Resize { columns: u32, rows: u32 },
    WorkingDirectory(String),
}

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
    TransferRetrying {
        attempt: u32,
        delay_seconds: u64,
        error: String,
    },
    TransferResumed,
    Connected,
    ShellReady(Sender<ShellInput>),
    ShellReconnecting {
        attempt: u32,
        delay_seconds: u64,
        error: String,
    },
    ShellReconnected,
    SystemDetected {
        profile_id: i64,
        os_id: String,
        cpu_cores: u32,
        memory_bytes: u64,
        disk_bytes: u64,
    },
    ShellOutput(String),
    ShellClosed,
    Conflict {
        source: String,
        target: String,
        reply: Sender<ConflictChoice>,
    },
    ExtractConflict {
        archive: String,
        target_dir: String,
        conflict_count: usize,
        reply: Sender<ConflictChoice>,
    },
    Finished(String),
    Error(String),
    RemoteListing {
        request_id: u64,
        profile_id: i64,
        path: String,
        entries: Vec<RemoteTreeEntry>,
    },
    RemoteListingFailed {
        request_id: u64,
        message: String,
    },
    RemoteActionFinished {
        message: String,
        refresh_path: String,
    },
}

/// 启动持续的交互式 SSH PTY。已建立过连接后如果网络中断，会保留输入通道并自动重连。
pub fn run_shell(
    profile: ServerProfile,
    secret: String,
    initial_working_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let (input_tx, input_rx) = mpsc::channel::<ShellInput>();
        let mut first_sender = Some(input_tx);
        let mut connected_once = false;
        let mut working_path = initial_working_path;
        let mut pty_size = (100_u32, 48_u32);
        let mut reconnect_attempt = 0_u32;

        loop {
            let result = run_shell_session(
                &profile,
                &secret,
                &tx,
                &input_rx,
                &mut first_sender,
                connected_once,
                &mut working_path,
                &mut pty_size,
            );
            // ShellReady consumes first_sender before entering the long-lived read loop.
            // A read failure in that first session is a disconnect, not a login failure.
            connected_once = shell_connected_once(connected_once, first_sender.is_none());
            match result {
                Ok(ShellSessionEnd::InputClosed) => break,
                Err(error) if !connected_once => {
                    let _ = tx.send(WorkerEvent::Error(format!("终端会话失败：{error:#}")));
                    break;
                }
                Ok(ShellSessionEnd::Disconnected) | Err(_) => {
                    reconnect_attempt = reconnect_attempt.saturating_add(1);
                    let delay_seconds = u64::from(reconnect_attempt.min(5)) * 2;
                    let error = result
                        .err()
                        .map(|error| format!("{error:#}"))
                        .unwrap_or_else(|| "远程连接已断开".into());
                    if tx
                        .send(WorkerEvent::ShellReconnecting {
                            attempt: reconnect_attempt,
                            delay_seconds,
                            error,
                        })
                        .is_err()
                        || !wait_for_shell_reconnect(
                            &input_rx,
                            Duration::from_secs(delay_seconds),
                            &mut working_path,
                            &mut pty_size,
                        )
                    {
                        break;
                    }
                }
            }
        }
        let _ = tx.send(WorkerEvent::ShellClosed);
    });
}

enum ShellSessionEnd {
    InputClosed,
    Disconnected,
}

fn shell_connected_once(previously_connected: bool, ready_sent: bool) -> bool {
    previously_connected || ready_sent
}

#[allow(clippy::too_many_arguments)]
fn run_shell_session(
    profile: &ServerProfile,
    secret: &str,
    tx: &Sender<WorkerEvent>,
    input_rx: &mpsc::Receiver<ShellInput>,
    first_sender: &mut Option<Sender<ShellInput>>,
    reconnecting: bool,
    working_path: &mut String,
    pty_size: &mut (u32, u32),
) -> Result<ShellSessionEnd> {
    let session = connect(profile, secret)?;
    if !reconnecting {
        if let Ok(facts) = detect_remote_system(&session) {
            let _ = tx.send(WorkerEvent::SystemDetected {
                profile_id: profile.id,
                os_id: facts.os_id,
                cpu_cores: facts.cpu_cores,
                memory_bytes: facts.memory_bytes,
                disk_bytes: facts.disk_bytes,
            });
        }
        if let Ok(overview) = read_server_overview(&session) {
            let _ = tx.send(WorkerEvent::ShellOutput(overview));
        }
    }
    let mut channel = session.channel_session()?;
    channel.request_pty("xterm-256color", None, Some((pty_size.0, pty_size.1, 0, 0)))?;
    let shell_command = if working_path.trim().is_empty() {
        "exec \"${SHELL:-/bin/sh}\" -i".to_owned()
    } else {
        format!(
            "cd -- {} 2>/dev/null || true; exec \"${{SHELL:-/bin/sh}}\" -i",
            shell_quote(working_path)
        )
    };
    channel.exec(&shell_command)?;
    session.set_blocking(false);

    if let Some(sender) = first_sender.take() {
        tx.send(WorkerEvent::ShellReady(sender))?;
    } else {
        tx.send(WorkerEvent::ShellReconnected)?;
    }
    let mut buffer = [0_u8; 8192];
    loop {
        loop {
            match input_rx.try_recv() {
                Ok(ShellInput::Text(input)) => {
                    channel.write_all(input.as_bytes())?;
                    channel.flush()?;
                }
                Ok(ShellInput::Resize { columns, rows }) => {
                    *pty_size = (columns, rows);
                    channel.request_pty_size(columns, rows, None, None)?;
                }
                Ok(ShellInput::WorkingDirectory(path)) => {
                    working_path.clone_from(&path);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    let _ = channel.close();
                    return Ok(ShellSessionEnd::InputClosed);
                }
            }
        }

        match channel.read(&mut buffer) {
            Ok(0) if channel.eof() => return Ok(ShellSessionEnd::Disconnected),
            Ok(0) => {}
            Ok(size) => {
                let output = String::from_utf8_lossy(&buffer[..size]).into_owned();
                if tx.send(WorkerEvent::ShellOutput(output)).is_err() {
                    return Ok(ShellSessionEnd::InputClosed);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error.into()),
        }

        if channel.eof() {
            return Ok(ShellSessionEnd::Disconnected);
        }
        std::thread::sleep(Duration::from_millis(16));
    }
}

struct DetectedSystem {
    os_id: String,
    cpu_cores: u32,
    memory_bytes: u64,
    disk_bytes: u64,
}

fn detect_remote_system(session: &Session) -> Result<DetectedSystem> {
    let mut channel = session.channel_session()?;
    channel.exec(
        ". /etc/os-release 2>/dev/null || true; \
         cores=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 0); \
         memory=$(awk '/MemTotal:/ {print $2 * 1024; exit}' /proc/meminfo 2>/dev/null); \
         disk=$(df -B1 -P / 2>/dev/null | awk 'NR==2 {print $2}'); \
         printf '%s\\t%s\\t%.0f\\t%s' \"${ID:-linux}\" \"${cores:-0}\" \"${memory:-0}\" \"${disk:-0}\"",
    )?;
    let mut output = String::new();
    channel.read_to_string(&mut output)?;
    channel.wait_close()?;
    let mut fields = output.trim().split('\t');
    let os_id = fields
        .next()
        .unwrap_or("linux")
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '-')
        .collect::<String>();
    Ok(DetectedSystem {
        os_id: if os_id.is_empty() {
            "linux".into()
        } else {
            os_id
        },
        cpu_cores: fields
            .next()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0),
        memory_bytes: fields
            .next()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0),
        disk_bytes: fields
            .next()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0),
    })
}

fn wait_for_shell_reconnect(
    input_rx: &mpsc::Receiver<ShellInput>,
    delay: Duration,
    working_path: &mut String,
    pty_size: &mut (u32, u32),
) -> bool {
    let started = std::time::Instant::now();
    while started.elapsed() < delay {
        match input_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(ShellInput::Resize { columns, rows }) => *pty_size = (columns, rows),
            Ok(ShellInput::WorkingDirectory(path)) => working_path.clone_from(&path),
            Ok(ShellInput::Text(_)) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return false,
        }
    }
    true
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
    session.set_keepalive(true, 20);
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
        let policy = Arc::new(Mutex::new(None));
        if let TransferJob::Upload {
            sources,
            remote_dir,
        } = &job
        {
            let result = run_parallel_upload(&profile, &secret, sources, remote_dir, &tx, &policy);
            match result {
                Ok(()) => {
                    let _ = tx.send(WorkerEvent::Finished("文件传输完成，已校验文件大小".into()));
                }
                Err(error) => {
                    let _ = tx.send(WorkerEvent::Error(format!("{error:#}")));
                }
            }
            return;
        }
        let mut completed = HashSet::new();
        let mut approved = HashSet::new();
        let mut retry_attempt = 0_u32;
        let result = loop {
            match run_transfer_attempt(
                &profile,
                &secret,
                &job,
                &tx,
                &policy,
                &mut completed,
                &mut approved,
                retry_attempt > 0,
            ) {
                Ok(()) => break Ok("文件传输完成，已校验文件大小".to_owned()),
                Err(error) if is_retryable_transfer_error(&error) && retry_attempt < 60 => {
                    retry_attempt += 1;
                    let delay_seconds = u64::from(retry_attempt.min(5)) * 2;
                    let _ = tx.send(WorkerEvent::TransferRetrying {
                        attempt: retry_attempt,
                        delay_seconds,
                        error: format!("{error:#}"),
                    });
                    std::thread::sleep(Duration::from_secs(delay_seconds));
                }
                Err(error) => break Err(error),
            }
        };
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

const UPLOAD_WORKER_COUNT: usize = 4;

fn run_parallel_upload(
    profile: &ServerProfile,
    secret: &str,
    sources: &[PathBuf],
    remote_dir: &str,
    tx: &Sender<WorkerEvent>,
    policy: &Arc<Mutex<Option<bool>>>,
) -> Result<()> {
    let mut directories = vec![PathBuf::from(remote_dir)];
    let mut files = Vec::new();
    for source in sources {
        let name = source.file_name().ok_or_else(|| anyhow!("无效本地路径"))?;
        collect_upload_jobs(
            source,
            &Path::new(remote_dir).join(name),
            &mut directories,
            &mut files,
            tx,
        )?;
    }

    let mut seen_directories = HashSet::new();
    directories.retain(|path| seen_directories.insert(path.clone()));
    directories.sort_by_key(|path| path.components().count());

    let mut seen_remote_files = HashSet::new();
    files.retain(|(_, remote)| seen_remote_files.insert(remote.clone()));
    let mut setup_attempt = 0_u32;
    loop {
        let result = (|| {
            let session = connect(profile, secret)?;
            let sftp = session.sftp()?;
            for directory in &directories {
                ensure_remote_dir(&sftp, directory)?;
            }
            Ok::<_, anyhow::Error>(())
        })();
        match result {
            Ok(()) => break,
            Err(error) if is_retryable_transfer_error(&error) && setup_attempt < 60 => {
                setup_attempt += 1;
                let delay_seconds = u64::from(setup_attempt.min(5)) * 2;
                let _ = tx.send(WorkerEvent::TransferRetrying {
                    attempt: setup_attempt,
                    delay_seconds,
                    error: format!("创建远程目录：{error:#}"),
                });
                std::thread::sleep(Duration::from_secs(delay_seconds));
            }
            Err(error) => return Err(error),
        }
    }

    let worker_count = upload_worker_count(files.len());
    if worker_count == 0 {
        return Ok(());
    }
    let _ = tx.send(WorkerEvent::Log(format!(
        "已启动 {worker_count} 路并发上传，共 {} 个文件",
        files.len()
    )));
    let queue = Arc::new(Mutex::new(VecDeque::from(files)));
    let mut workers = Vec::with_capacity(worker_count);
    for _ in 0..worker_count {
        let profile = profile.clone();
        let secret = secret.to_owned();
        let tx = tx.clone();
        let queue = Arc::clone(&queue);
        let policy = Arc::clone(policy);
        workers.push(std::thread::spawn(move || {
            upload_worker(profile, secret, tx, queue, policy)
        }));
    }

    let mut first_error = None;
    for worker in workers {
        match worker.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) if first_error.is_none() => first_error = Some(error),
            Err(_) if first_error.is_none() => first_error = Some(anyhow!("并发上传线程异常退出")),
            _ => {}
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn upload_worker_count(file_count: usize) -> usize {
    file_count.min(UPLOAD_WORKER_COUNT)
}

fn collect_upload_jobs(
    local: &Path,
    remote: &Path,
    directories: &mut Vec<PathBuf>,
    files: &mut Vec<(PathBuf, PathBuf)>,
    tx: &Sender<WorkerEvent>,
) -> Result<()> {
    let metadata = match local.metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let _ = tx.send(WorkerEvent::TransferSkipped {
                path: remote.display().to_string(),
                total: 0,
            });
            let _ = tx.send(WorkerEvent::Log(format!(
                "已跳过扫描期间消失的本地文件：{}",
                local.display()
            )));
            return Ok(());
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("无法读取本地源文件属性：{}", local.display()));
        }
    };
    if !metadata.is_dir() {
        files.push((local.to_owned(), remote.to_owned()));
        return Ok(());
    }
    directories.push(remote.to_owned());
    for entry in
        fs::read_dir(local).with_context(|| format!("无法读取本地目录：{}", local.display()))?
    {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("遍历本地目录失败：{}", local.display()));
            }
        };
        collect_upload_jobs(
            &entry.path(),
            &remote.join(entry.file_name()),
            directories,
            files,
            tx,
        )?;
    }
    Ok(())
}

fn upload_worker(
    profile: ServerProfile,
    secret: String,
    tx: Sender<WorkerEvent>,
    queue: Arc<Mutex<VecDeque<(PathBuf, PathBuf)>>>,
    policy: Arc<Mutex<Option<bool>>>,
) -> Result<()> {
    let mut connection: Option<(Session, Sftp)> = None;
    let mut completed = HashSet::new();
    let mut approved = HashSet::new();
    loop {
        let Some((local, remote)) = queue
            .lock()
            .map_err(|_| anyhow!("上传队列状态异常"))?
            .pop_front()
        else {
            return Ok(());
        };
        let mut retry_attempt = 0_u32;
        loop {
            if connection.is_none() {
                match connect(&profile, &secret).and_then(|session| {
                    let sftp = session.sftp()?;
                    Ok((session, sftp))
                }) {
                    Ok(connected) => {
                        connection = Some(connected);
                        if retry_attempt > 0 {
                            let _ = tx.send(WorkerEvent::TransferResumed);
                        }
                    }
                    Err(error) if is_retryable_transfer_error(&error) && retry_attempt < 60 => {
                        retry_attempt += 1;
                        let delay_seconds = u64::from(retry_attempt.min(5)) * 2;
                        let _ = tx.send(WorkerEvent::TransferRetrying {
                            attempt: retry_attempt,
                            delay_seconds,
                            error: format!("{}：{error:#}", remote.display()),
                        });
                        std::thread::sleep(Duration::from_secs(delay_seconds));
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            }
            let sftp = &connection.as_ref().expect("上传连接应已建立").1;
            let result = remote
                .parent()
                .map_or(Ok(()), |parent| ensure_remote_dir(sftp, parent))
                .and_then(|_| {
                    upload_path(
                        sftp,
                        &local,
                        &remote,
                        &tx,
                        &policy,
                        &mut completed,
                        &mut approved,
                    )
                });
            match result {
                Ok(()) => break,
                Err(error) if is_retryable_transfer_error(&error) && retry_attempt < 60 => {
                    retry_attempt += 1;
                    connection = None;
                    let delay_seconds = u64::from(retry_attempt.min(5)) * 2;
                    let _ = tx.send(WorkerEvent::TransferRetrying {
                        attempt: retry_attempt,
                        delay_seconds,
                        error: format!("{}：{error:#}", remote.display()),
                    });
                    std::thread::sleep(Duration::from_secs(delay_seconds));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

fn run_transfer_attempt(
    profile: &ServerProfile,
    secret: &str,
    job: &TransferJob,
    tx: &Sender<WorkerEvent>,
    policy: &Arc<Mutex<Option<bool>>>,
    completed: &mut HashSet<String>,
    approved: &mut HashSet<String>,
    resuming: bool,
) -> Result<()> {
    let session = connect(profile, secret)?;
    let sftp = session.sftp()?;
    if resuming {
        let _ = tx.send(WorkerEvent::TransferResumed);
    }
    match job {
        TransferJob::Upload {
            sources,
            remote_dir,
        } => {
            ensure_remote_dir(&sftp, Path::new(remote_dir))?;
            for source in sources {
                let name = source.file_name().ok_or_else(|| anyhow!("无效本地路径"))?;
                upload_path(
                    &sftp,
                    source,
                    &Path::new(remote_dir).join(name),
                    tx,
                    policy,
                    completed,
                    approved,
                )?;
            }
        }
        TransferJob::Download {
            remote_path,
            local_dir,
        } => {
            fs::create_dir_all(local_dir)?;
            let name = Path::new(remote_path)
                .file_name()
                .ok_or_else(|| anyhow!("无效远程路径"))?;
            download_path(
                &sftp,
                Path::new(remote_path),
                &local_dir.join(name),
                tx,
                policy,
                completed,
                approved,
            )?;
        }
    }
    Ok(())
}

fn is_retryable_transfer_error(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<ssh2::Error>()
            .is_some_and(|error| matches!(error.code(), ErrorCode::Session(_)))
            || cause.downcast_ref::<std::io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::NotConnected
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::UnexpectedEof
                )
            })
    }) || error.to_string().contains("传输连接中断")
}

pub fn run_list_remote(
    profile: ServerProfile,
    secret: String,
    requested_path: String,
    request_id: u64,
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
                    request_id,
                    profile_id,
                    path,
                    entries,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::RemoteListingFailed {
                    request_id,
                    message: format!("读取远程目录失败：{error:#}"),
                });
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

pub fn run_remote_extract(
    profile: ServerProfile,
    secret: String,
    archive_path: String,
    target_dir: String,
    refresh_path: String,
    tx: Sender<WorkerEvent>,
) {
    std::thread::spawn(move || {
        let result = (|| -> Result<()> {
            let session = connect(&profile, &secret)?;
            let archive_kind = remote_archive_kind(&archive_path)
                .ok_or_else(|| anyhow!("不支持的压缩格式：{archive_path}"))?;
            let entries = list_remote_archive_entries(&session, &archive_path, archive_kind)?;
            validate_archive_entries(&entries)?;

            let sftp = session.sftp()?;
            ensure_remote_dir(&sftp, Path::new(&target_dir))?;
            let conflict_count = entries
                .iter()
                .filter(|entry| !entry.ends_with('/'))
                .filter(|entry| {
                    let normalized = entry.trim_start_matches("./");
                    remote_exists(&sftp, &Path::new(&target_dir).join(normalized))
                })
                .count();
            let overwrite = if conflict_count == 0 {
                true
            } else {
                let (reply_tx, reply_rx) = mpsc::channel();
                tx.send(WorkerEvent::ExtractConflict {
                    archive: archive_path.clone(),
                    target_dir: target_dir.clone(),
                    conflict_count,
                    reply: reply_tx,
                })?;
                match reply_rx.recv()? {
                    ConflictChoice::Overwrite | ConflictChoice::OverwriteAll => true,
                    ConflictChoice::Skip | ConflictChoice::SkipAll => false,
                    ConflictChoice::Cancel => return Err(anyhow!("用户取消解压")),
                }
            };

            let command =
                remote_extract_command(&archive_path, &target_dir, archive_kind, overwrite)?;
            run_remote_capture(&session, &command)?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                let _ = tx.send(WorkerEvent::RemoteActionFinished {
                    message: format!("已解压到：{target_dir}"),
                    refresh_path,
                });
            }
            Err(error) => {
                let _ = tx.send(WorkerEvent::Error(format!("解压失败：{error:#}")));
            }
        }
    });
}

#[derive(Clone, Copy)]
enum RemoteArchiveKind {
    Tar,
    Zip,
    Gzip,
}

fn remote_archive_kind(path: &str) -> Option<RemoteArchiveKind> {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".tar.gz")
        || lower.ends_with(".tgz")
        || lower.ends_with(".tar.bz2")
        || lower.ends_with(".tbz2")
        || lower.ends_with(".tar.xz")
        || lower.ends_with(".txz")
        || lower.ends_with(".tar")
    {
        Some(RemoteArchiveKind::Tar)
    } else if lower.ends_with(".zip") {
        Some(RemoteArchiveKind::Zip)
    } else if lower.ends_with(".gz") {
        Some(RemoteArchiveKind::Gzip)
    } else {
        None
    }
}

fn list_remote_archive_entries(
    session: &Session,
    archive_path: &str,
    kind: RemoteArchiveKind,
) -> Result<Vec<String>> {
    if matches!(kind, RemoteArchiveKind::Gzip) {
        let name = Path::new(archive_path)
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".gz"))
            .filter(|name| !name.is_empty())
            .ok_or_else(|| anyhow!("无法确定 gzip 解压后的文件名"))?;
        return Ok(vec![name.to_owned()]);
    }
    let command = match kind {
        RemoteArchiveKind::Tar => format!("tar -tf {}", shell_quote(archive_path)),
        RemoteArchiveKind::Zip => format!("unzip -Z1 {}", shell_quote(archive_path)),
        RemoteArchiveKind::Gzip => unreachable!(),
    };
    let output = run_remote_capture(session, &command)?;
    Ok(output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect())
}

fn validate_archive_entries(entries: &[String]) -> Result<()> {
    for entry in entries {
        let normalized = entry.trim_start_matches("./").trim_end_matches('/');
        if normalized.is_empty() {
            continue;
        }
        if normalized.contains("\\..\\")
            || normalized.starts_with("..\\")
            || Path::new(normalized).components().any(|component| {
                !matches!(
                    component,
                    std::path::Component::Normal(_) | std::path::Component::CurDir
                )
            })
        {
            return Err(anyhow!("压缩包包含不安全路径，已停止解压：{entry}"));
        }
    }
    Ok(())
}

fn remote_extract_command(
    archive_path: &str,
    target_dir: &str,
    kind: RemoteArchiveKind,
    overwrite: bool,
) -> Result<String> {
    Ok(match kind {
        RemoteArchiveKind::Tar if overwrite => format!(
            "tar -xf {} -C {}",
            shell_quote(archive_path),
            shell_quote(target_dir)
        ),
        RemoteArchiveKind::Tar => format!(
            "tar --skip-old-files -xf {} -C {}",
            shell_quote(archive_path),
            shell_quote(target_dir)
        ),
        RemoteArchiveKind::Zip => format!(
            "unzip {} -q {} -d {}",
            if overwrite { "-o" } else { "-n" },
            shell_quote(archive_path),
            shell_quote(target_dir)
        ),
        RemoteArchiveKind::Gzip => {
            let output_name = Path::new(archive_path)
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_suffix(".gz"))
                .ok_or_else(|| anyhow!("无法确定 gzip 解压后的文件名"))?;
            let output_path = Path::new(target_dir).join(output_name);
            if overwrite {
                format!(
                    "gzip -dc -- {} > {}",
                    shell_quote(archive_path),
                    shell_quote(&output_path.display().to_string())
                )
            } else {
                format!(
                    "test -e {} || gzip -dc -- {} > {}",
                    shell_quote(&output_path.display().to_string()),
                    shell_quote(archive_path),
                    shell_quote(&output_path.display().to_string())
                )
            }
        }
    })
}

fn run_remote_capture(session: &Session, command: &str) -> Result<String> {
    let mut channel = session.channel_session()?;
    channel.exec(command)?;
    let mut stdout = String::new();
    channel.read_to_string(&mut stdout)?;
    let mut stderr = String::new();
    channel.stderr().read_to_string(&mut stderr)?;
    channel.wait_close()?;
    let exit_status = channel.exit_status()?;
    if exit_status != 0 {
        return Err(anyhow!(if stderr.trim().is_empty() {
            format!("远程命令退出状态：{exit_status}")
        } else {
            stderr.trim().to_owned()
        }));
    }
    Ok(stdout)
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
    policy: &Arc<Mutex<Option<bool>>>,
) -> Result<bool> {
    let mut policy = policy.lock().map_err(|_| anyhow!("覆盖策略状态异常"))?;
    if let Some(value) = *policy {
        return Ok(value);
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
    policy: &Arc<Mutex<Option<bool>>>,
    completed: &mut HashSet<String>,
    approved: &mut HashSet<String>,
) -> Result<()> {
    let display_path = remote.display().to_string();
    if completed.contains(&display_path) {
        return Ok(());
    }
    let metadata = match local.metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            skip_missing_upload(local, remote, tx, completed);
            return Ok(());
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("无法读取本地源文件属性：{}", local.display()));
        }
    };
    if metadata.is_dir() {
        ensure_remote_dir(sftp, remote)?;
        let entries = match fs::read_dir(local) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                skip_missing_upload(local, remote, tx, completed);
                return Ok(());
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("无法读取本地目录：{}", local.display()));
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    let _ = tx.send(WorkerEvent::Log(format!(
                        "已忽略扫描期间消失的本地文件：{}",
                        local.display()
                    )));
                    continue;
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("遍历本地目录失败：{}", local.display()));
                }
            };
            upload_path(
                sftp,
                &entry.path(),
                &remote.join(entry.file_name()),
                tx,
                policy,
                completed,
                approved,
            )?;
        }
        return Ok(());
    }
    let total = metadata.len();
    if !approved.contains(&display_path)
        && remote_exists(sftp, remote)
        && !decide(
            &local.display().to_string(),
            &remote.display().to_string(),
            tx,
            policy,
        )?
    {
        let _ = tx.send(WorkerEvent::TransferSkipped {
            path: display_path.clone(),
            total,
        });
        completed.insert(display_path);
        return Ok(());
    }
    approved.insert(display_path.clone());
    let temp = PathBuf::from(format!(
        "{}.rustssh-upload-{}",
        remote.display(),
        std::process::id()
    ));
    let mut resume_offset = sftp
        .stat(&temp)
        .ok()
        .and_then(|stat| stat.size)
        .unwrap_or(0);
    if resume_offset > total {
        let _ = sftp.unlink(&temp);
        resume_offset = 0;
    }
    let mut source = match File::open(local) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            skip_missing_upload(local, remote, tx, completed);
            return Ok(());
        }
        Err(error) => {
            return Err(error).with_context(|| format!("无法打开本地源文件：{}", local.display()));
        }
    };
    source
        .seek(SeekFrom::Start(resume_offset))
        .with_context(|| format!("无法定位本地源文件断点：{}", local.display()))?;
    let mut target = sftp.open_mode(
        &temp,
        OpenFlags::WRITE
            | OpenFlags::CREATE
            | if resume_offset == 0 {
                OpenFlags::TRUNCATE
            } else {
                OpenFlags::empty()
            },
        0o644,
        OpenType::File,
    )?;
    target.seek(SeekFrom::Start(resume_offset))?;
    let _ = tx.send(WorkerEvent::TransferStarted {
        path: display_path.clone(),
        total,
    });
    if resume_offset > 0 {
        let _ = tx.send(WorkerEvent::TransferProgress {
            path: display_path.clone(),
            transferred: resume_offset,
            total,
        });
        let _ = tx.send(WorkerEvent::Log(format!(
            "从 {} 继续上传 {}",
            resume_offset,
            remote.display()
        )));
    }
    copy_with_progress(
        &mut source,
        &mut target,
        &display_path,
        total,
        resume_offset,
        false,
        true,
        tx,
    )?;
    target
        .flush()
        .map_err(|error| anyhow!("传输连接中断：刷新远程文件失败：{error}"))?;
    drop(target);
    let uploaded_size = sftp.stat(&temp)?.size.unwrap_or(0);
    if uploaded_size != total {
        return Err(anyhow!(
            "上传完整性校验失败：{}，期望 {total} 字节，实际 {uploaded_size} 字节",
            remote.display()
        ));
    }
    replace_remote_file(sftp, &temp, remote)?;
    let _ = tx.send(WorkerEvent::TransferCompleted {
        path: display_path.clone(),
        total,
    });
    let _ = tx.send(WorkerEvent::Log(format!("已上传 {}", remote.display())));
    completed.insert(display_path);
    Ok(())
}

fn skip_missing_upload(
    local: &Path,
    remote: &Path,
    tx: &Sender<WorkerEvent>,
    completed: &mut HashSet<String>,
) {
    let display_path = remote.display().to_string();
    let _ = tx.send(WorkerEvent::TransferSkipped {
        path: display_path.clone(),
        total: 0,
    });
    let _ = tx.send(WorkerEvent::Log(format!(
        "已跳过不存在的本地源文件：{}",
        local.display()
    )));
    completed.insert(display_path);
}

fn download_path(
    sftp: &Sftp,
    remote: &Path,
    local: &Path,
    tx: &Sender<WorkerEvent>,
    policy: &Arc<Mutex<Option<bool>>>,
    completed: &mut HashSet<String>,
    approved: &mut HashSet<String>,
) -> Result<()> {
    let stat = sftp.stat(remote)?;
    if is_remote_dir(&stat) {
        fs::create_dir_all(local)?;
        for (child, _) in sftp.readdir(remote)? {
            if let Some(name) = child.file_name() {
                download_path(
                    sftp,
                    &child,
                    &local.join(name),
                    tx,
                    policy,
                    completed,
                    approved,
                )?;
            }
        }
        return Ok(());
    }
    let total = stat.size.unwrap_or(0);
    let display_path = remote.display().to_string();
    if completed.contains(&display_path) {
        return Ok(());
    }
    if !approved.contains(&display_path)
        && local.exists()
        && !decide(
            &remote.display().to_string(),
            &local.display().to_string(),
            tx,
            policy,
        )?
    {
        let _ = tx.send(WorkerEvent::TransferSkipped {
            path: display_path.clone(),
            total,
        });
        completed.insert(display_path);
        return Ok(());
    }
    approved.insert(display_path.clone());
    if let Some(parent) = local.parent() {
        fs::create_dir_all(parent)?;
    }
    let temp = local.with_extension("rustssh-download");
    let mut source = sftp.open(remote)?;
    let mut resume_offset = temp.metadata().map(|metadata| metadata.len()).unwrap_or(0);
    if resume_offset > total {
        let _ = fs::remove_file(&temp);
        resume_offset = 0;
    }
    source.seek(SeekFrom::Start(resume_offset))?;
    let mut target = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(resume_offset == 0)
        .open(&temp)?;
    target.seek(SeekFrom::Start(resume_offset))?;
    let _ = tx.send(WorkerEvent::TransferStarted {
        path: display_path.clone(),
        total,
    });
    if resume_offset > 0 {
        let _ = tx.send(WorkerEvent::TransferProgress {
            path: display_path.clone(),
            transferred: resume_offset,
            total,
        });
        let _ = tx.send(WorkerEvent::Log(format!(
            "从 {} 继续下载 {}",
            resume_offset,
            remote.display()
        )));
    }
    copy_with_progress(
        &mut source,
        &mut target,
        &display_path,
        total,
        resume_offset,
        true,
        false,
        tx,
    )?;
    target.flush()?;
    target.sync_all()?;
    drop(target);
    let downloaded_size = temp.metadata()?.len();
    if downloaded_size != total {
        return Err(anyhow!(
            "下载完整性校验失败：{}，期望 {total} 字节，实际 {downloaded_size} 字节",
            remote.display()
        ));
    }
    replace_local_file(&temp, local)?;
    let _ = tx.send(WorkerEvent::TransferCompleted {
        path: display_path.clone(),
        total,
    });
    let _ = tx.send(WorkerEvent::Log(format!("已下载 {}", local.display())));
    completed.insert(display_path);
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

fn replace_local_file(temp: &Path, target: &Path) -> Result<()> {
    if !target.exists() {
        return fs::rename(temp, target)
            .with_context(|| format!("无法把已完成的临时文件安装为 {}", target.display()));
    }

    let backup = target.with_extension(format!("cloudbridge-backup-{}", std::process::id()));
    let _ = fs::remove_file(&backup);
    fs::rename(target, &backup).with_context(|| format!("无法备份原文件 {}", target.display()))?;
    match fs::rename(temp, target) {
        Ok(()) => {
            let _ = fs::remove_file(backup);
            Ok(())
        }
        Err(install_error) => {
            let restore_result = fs::rename(&backup, target);
            if let Err(restore_error) = restore_result {
                Err(anyhow!(
                    "替换 {} 失败：{install_error}；恢复原文件也失败：{restore_error}；备份保留在 {}",
                    target.display(),
                    backup.display()
                ))
            } else {
                Err(anyhow!(
                    "替换 {} 失败：{install_error}；原文件已恢复",
                    target.display()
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
    initial_transferred: u64,
    retry_read_error: bool,
    retry_write_error: bool,
    tx: &Sender<WorkerEvent>,
) -> Result<()> {
    let mut buffer = [0_u8; 64 * 1024];
    let mut transferred = initial_transferred;
    let mut last_reported = initial_transferred;
    loop {
        let size = source.read(&mut buffer).map_err(|error| {
            if retry_read_error {
                anyhow!("传输连接中断：读取数据失败：{error}")
            } else {
                error.into()
            }
        })?;
        if size == 0 {
            break;
        }
        target.write_all(&buffer[..size]).map_err(|error| {
            if retry_write_error {
                anyhow!("传输连接中断：写入数据失败：{error}")
            } else {
                error.into()
            }
        })?;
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
    if transferred != total && retry_read_error {
        return Err(anyhow!(
            "传输连接中断：远程文件提前结束，期望 {total} 字节，实际读取 {transferred} 字节"
        ));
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

#[cfg(test)]
mod tests {
    #[test]
    fn first_session_read_failure_retains_connected_state() {
        assert!(super::shell_connected_once(false, true));
        assert!(super::shell_connected_once(true, false));
        assert!(!super::shell_connected_once(false, false));
    }
    use super::{
        WorkerEvent, collect_upload_jobs, copy_with_progress, is_retryable_transfer_error,
        remote_archive_kind, replace_local_file, skip_missing_upload, upload_worker_count,
        validate_archive_entries,
    };
    use anyhow::Error;
    use std::{
        collections::HashSet,
        fs,
        io::{Cursor, Seek, SeekFrom},
        path::Path,
        sync::mpsc,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn resumes_copy_from_existing_offset() {
        let (tx, rx) = mpsc::channel();
        let mut source = Cursor::new(b"def".to_vec());
        let mut target = Cursor::new(b"abcxxx".to_vec());
        target.seek(SeekFrom::Start(3)).unwrap();

        copy_with_progress(
            &mut source,
            &mut target,
            "/remote/file",
            6,
            3,
            false,
            false,
            &tx,
        )
        .unwrap();

        assert_eq!(&target.into_inner()[..6], b"abcdef");
        assert!(rx.try_iter().any(|event| matches!(
            event,
            WorkerEvent::TransferProgress {
                transferred: 6,
                total: 6,
                ..
            }
        )));
    }

    #[test]
    fn marks_early_remote_eof_as_retryable() {
        let (tx, _) = mpsc::channel();
        let mut source = Cursor::new(b"de".to_vec());
        let mut target = Cursor::new(b"abcxxxxx".to_vec());
        target.seek(SeekFrom::Start(3)).unwrap();

        let error = copy_with_progress(
            &mut source,
            &mut target,
            "/remote/file",
            8,
            3,
            true,
            false,
            &tx,
        )
        .unwrap_err();
        assert!(is_retryable_transfer_error(&error));
    }

    #[test]
    fn retries_network_errors_but_not_local_permission_errors() {
        let reset = Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        let denied = Error::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert!(is_retryable_transfer_error(&reset));
        assert!(!is_retryable_transfer_error(&denied));
    }

    #[test]
    fn replaces_local_file_only_after_temp_is_complete() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "cloudbridge-replace-test-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&directory).unwrap();
        let target = directory.join("file.bin");
        let temp = directory.join("file.part");
        fs::write(&target, b"old").unwrap();
        fs::write(&temp, b"complete").unwrap();

        replace_local_file(&temp, &target).unwrap();

        assert_eq!(fs::read(&target).unwrap(), b"complete");
        assert!(!temp.exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn missing_upload_source_is_skipped_without_failing_the_job() {
        let (tx, rx) = mpsc::channel();
        let mut completed = HashSet::new();
        skip_missing_upload(
            Path::new("/local/disappeared.js"),
            Path::new("/remote/disappeared.js"),
            &tx,
            &mut completed,
        );

        assert!(completed.contains("/remote/disappeared.js"));
        assert!(matches!(
            rx.recv().unwrap(),
            WorkerEvent::TransferSkipped { path, total }
                if path == "/remote/disappeared.js" && total == 0
        ));
    }

    #[test]
    fn caps_parallel_uploads_at_four_workers() {
        assert_eq!(upload_worker_count(0), 0);
        assert_eq!(upload_worker_count(1), 1);
        assert_eq!(upload_worker_count(1_049), 4);
    }

    #[test]
    fn collects_nested_upload_files_before_starting_workers() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "cloudbridge-upload-collection-test-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(directory.join("assets/css")).unwrap();
        fs::write(directory.join("index.html"), b"index").unwrap();
        fs::write(directory.join("assets/css/app.css"), b"css").unwrap();

        let (tx, _) = mpsc::channel();
        let mut directories = Vec::new();
        let mut files = Vec::new();
        collect_upload_jobs(
            &directory,
            Path::new("/srv/site"),
            &mut directories,
            &mut files,
            &tx,
        )
        .unwrap();

        assert!(directories.contains(&Path::new("/srv/site/assets/css").to_path_buf()));
        assert!(
            files
                .iter()
                .any(|(_, remote)| remote == Path::new("/srv/site/index.html"))
        );
        assert!(
            files
                .iter()
                .any(|(_, remote)| remote == Path::new("/srv/site/assets/css/app.css"))
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recognizes_supported_remote_archive_formats() {
        assert!(remote_archive_kind("site.tar.gz").is_some());
        assert!(remote_archive_kind("site.TGZ").is_some());
        assert!(remote_archive_kind("site.zip").is_some());
        assert!(remote_archive_kind("bundle.tar.xz").is_some());
        assert!(remote_archive_kind("notes.txt").is_none());
    }

    #[test]
    fn rejects_archive_paths_that_escape_the_current_directory() {
        assert!(validate_archive_entries(&["assets/app.js".into()]).is_ok());
        assert!(validate_archive_entries(&["../etc/passwd".into()]).is_err());
        assert!(validate_archive_entries(&["/root/.ssh/authorized_keys".into()]).is_err());
        assert!(validate_archive_entries(&["..\\secret.txt".into()]).is_err());
    }
}
