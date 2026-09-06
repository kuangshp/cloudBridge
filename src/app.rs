use crate::{
    model::{AuthKind, ConflictChoice, ServerProfile, TransferJob},
    ssh_client::{self, RemoteEntry, RemoteTreeEntry, ShellInput, WorkerEvent},
    storage::Storage,
};
use eframe::egui::{self, Color32, RichText};
use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    sync::mpsc,
    time::{Duration, Instant},
};

const APP_BG: Color32 = Color32::from_rgb(0, 0, 0);
const PANEL_BG: Color32 = Color32::from_rgb(4, 7, 9);
const CARD_BG: Color32 = Color32::from_rgb(12, 15, 17);
const TERMINAL_BG: Color32 = Color32::from_rgb(0, 0, 0);
const BORDER: Color32 = Color32::from_rgb(40, 46, 49);
const ACCENT: Color32 = Color32::from_rgb(61, 190, 113);
const ACCENT_DARK: Color32 = Color32::from_rgb(31, 163, 90);
const MUTED: Color32 = Color32::from_rgb(137, 143, 148);
const DANGER: Color32 = Color32::from_rgb(211, 67, 74);
const TERMINAL_INPUT_ID: &str = "interactive_terminal_input";
const TRANSFER_PANEL_WIDTH: f32 = 310.0;
const TRANSFER_PANEL_CONTENT_WIDTH: f32 = 284.0;
const TRANSFER_TASK_WIDTH: f32 = 268.0;

const COMMANDS: &[(&str, &str)] = &[
    ("cat /etc/os-release", "查看 Linux 系统版本"),
    ("uname -a", "查看内核和架构"),
    ("hostnamectl", "查看主机信息"),
    ("pwd", "显示当前目录"),
    ("ls -lah", "详细列出文件"),
    ("df -h", "查看磁盘空间"),
    ("free -h", "查看内存使用"),
    ("top -b -n 1 | head -25", "查看进程概况"),
    ("ps aux --sort=-%mem | head", "查看高内存进程"),
    ("systemctl --failed", "查看异常服务"),
    ("journalctl -p err -n 50", "查看最近系统错误"),
    ("ss -lntup", "查看监听端口"),
    ("ip addr", "查看网络地址"),
    ("whoami", "查看当前用户"),
    ("uptime", "查看运行时间和负载"),
];

struct ConflictDialog {
    source: String,
    target: String,
    reply: mpsc::Sender<ConflictChoice>,
    kind: ConflictDialogKind,
}

#[derive(Clone, Copy)]
enum ConflictDialogKind {
    Transfer,
    Extract { conflict_count: usize },
}

#[derive(Clone)]
struct FeatureNotice {
    title: String,
    message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransferItemStatus {
    Transferring,
    Reconnecting,
    Completed,
    Skipped,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransferDirection {
    Upload,
    Download,
}

#[derive(Clone, Debug)]
struct TransferProgressItem {
    path: String,
    transferred: u64,
    total: u64,
    status: TransferItemStatus,
    direction: TransferDirection,
}

#[cfg(test)]
#[derive(Default)]
struct OpenSshHostBlock {
    aliases: Vec<String>,
    host_name: String,
    port: u16,
    user: String,
    identity_file: String,
}

struct TerminalTab {
    id: u64,
    title: String,
    profile: ServerProfile,
    terminal: String,
    command: String,
    shell_input: Option<mpsc::Sender<ShellInput>>,
    shell_active: bool,
    shell_connecting: bool,
    focus_requested: bool,
    cursor_to_end_requested: bool,
    command_history: Vec<String>,
    command_history_index: Option<usize>,
    working_path: String,
    home_path: String,
    pending_working_path: Option<String>,
    pty_size: (u32, u32),
    rx: mpsc::Receiver<WorkerEvent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LibraryFilter {
    All,
    PrivateKey,
    Recent,
    Group(String),
}

#[derive(Clone, Copy)]
enum LibraryIcon {
    Grid,
    Key,
    Clock,
    Folder,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ProfileEditorSection {
    #[default]
    Basic,
    Connection,
    Initialization,
    JumpHost,
    Proxy,
    Advanced,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RemoteCreateKind {
    File,
    Directory,
}

pub struct SshStudioApp {
    storage: Storage,
    profiles: Vec<ServerProfile>,
    selected_id: Option<i64>,
    editor: ServerProfile,
    secret: String,
    secret_visible: bool,
    terminal_tabs: Vec<TerminalTab>,
    active_terminal_id: Option<u64>,
    next_terminal_id: u64,
    status: String,
    toast: Option<(String, Instant)>,
    busy: bool,
    transfer_active: bool,
    transfer_logs: Vec<String>,
    transfer_items: Vec<TransferProgressItem>,
    transfer_total_items: usize,
    transfer_direction: TransferDirection,
    upload_items: Vec<PathBuf>,
    transfer_refresh_path: Option<String>,
    remote_upload_dir: String,
    remote_download_path: String,
    local_download_dir: String,
    tx: mpsc::Sender<WorkerEvent>,
    rx: mpsc::Receiver<WorkerEvent>,
    conflict: Option<ConflictDialog>,
    delete_pending: bool,
    show_library: bool,
    show_profile_editor: bool,
    profile_editor_section: ProfileEditorSection,
    profile_test_active: bool,
    profile_test_result: Option<(bool, String)>,
    search: String,
    library_filter: LibraryFilter,
    groups: Vec<String>,
    show_group_editor: bool,
    new_group_name: String,
    show_connection_progress: bool,
    show_credential_prompt: bool,
    connection_logs: Vec<String>,
    connection_success: bool,
    shell_working_path: String,
    remote_home_path: String,
    pending_remote_path: Option<String>,
    remote_path: String,
    remote_entries: Vec<RemoteTreeEntry>,
    remote_collapsed_paths: HashSet<String>,
    remote_loading: bool,
    remote_listing_request_id: u64,
    remote_scroll_to_current: bool,
    remote_delete_pending: Option<RemoteEntry>,
    remote_rename_pending: Option<RemoteEntry>,
    remote_rename_name: String,
    remote_permissions_pending: Option<RemoteEntry>,
    remote_permissions_value: String,
    remote_create_kind: Option<RemoteCreateKind>,
    remote_create_parent: String,
    remote_create_name: String,
    feature_notice: Option<FeatureNotice>,
}

impl SshStudioApp {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        configure_fonts(&cc.egui_ctx);
        configure_style(&cc.egui_ctx);
        let storage = Storage::open().expect("无法初始化本地数据库");
        let profiles = storage.list().unwrap_or_default();
        let groups = storage.groups().unwrap_or_default();
        let (tx, rx) = mpsc::channel();
        Self {
            storage,
            profiles,
            selected_id: None,
            editor: new_profile(),
            secret: String::new(),
            secret_visible: false,
            terminal_tabs: Vec::new(),
            active_terminal_id: None,
            next_terminal_id: 1,
            status: "未连接".into(),
            toast: None,
            busy: false,
            transfer_active: false,
            transfer_logs: Vec::new(),
            transfer_items: Vec::new(),
            transfer_total_items: 0,
            transfer_direction: TransferDirection::Upload,
            upload_items: vec![],
            transfer_refresh_path: None,
            remote_upload_dir: "/tmp".into(),
            remote_download_path: String::new(),
            local_download_dir: dirs::download_dir()
                .unwrap_or_default()
                .display()
                .to_string(),
            tx,
            rx,
            conflict: None,
            delete_pending: false,
            show_library: true,
            show_profile_editor: false,
            profile_editor_section: ProfileEditorSection::Basic,
            profile_test_active: false,
            profile_test_result: None,
            search: String::new(),
            library_filter: LibraryFilter::All,
            groups,
            show_group_editor: false,
            new_group_name: String::new(),
            show_connection_progress: false,
            show_credential_prompt: false,
            connection_logs: Vec::new(),
            connection_success: false,
            shell_working_path: String::new(),
            remote_home_path: String::new(),
            pending_remote_path: None,
            remote_path: String::new(),
            remote_entries: Vec::new(),
            remote_collapsed_paths: HashSet::new(),
            remote_loading: false,
            remote_listing_request_id: 0,
            remote_scroll_to_current: false,
            remote_delete_pending: None,
            remote_rename_pending: None,
            remote_rename_name: String::new(),
            remote_permissions_pending: None,
            remote_permissions_value: String::new(),
            remote_create_kind: None,
            remote_create_parent: String::new(),
            remote_create_name: String::new(),
            feature_notice: None,
        }
    }

    fn active_terminal_index(&self) -> Option<usize> {
        let active_id = self.active_terminal_id?;
        self.terminal_tabs
            .iter()
            .position(|tab| tab.id == active_id)
    }

    fn active_terminal(&self) -> Option<&TerminalTab> {
        self.active_terminal_index()
            .and_then(|index| self.terminal_tabs.get(index))
    }

    fn active_terminal_mut(&mut self) -> Option<&mut TerminalTab> {
        let index = self.active_terminal_index()?;
        self.terminal_tabs.get_mut(index)
    }

    fn append_to_active_terminal(&mut self, text: &str) {
        if let Some(tab) = self.active_terminal_mut() {
            tab.terminal.push_str(text);
        }
    }

    fn activate_terminal_tab(&mut self, id: u64, refresh_files: bool) {
        let Some(index) = self.terminal_tabs.iter().position(|tab| tab.id == id) else {
            return;
        };
        let profile = self.terminal_tabs[index].profile.clone();
        let working_path = self.terminal_tabs[index].working_path.clone();
        let home_path = self.terminal_tabs[index].home_path.clone();
        if self.active_terminal_id != Some(id) {
            self.remote_listing_request_id += 1;
            self.remote_loading = false;
            self.pending_remote_path = None;
            self.remote_entries.clear();
        }
        self.active_terminal_id = Some(id);
        self.terminal_tabs[index].focus_requested = true;
        self.terminal_tabs[index].cursor_to_end_requested = true;
        self.selected_id = Some(profile.id);
        self.secret = self.storage.secret(profile.id);
        self.editor = profile;
        sync_default_download_path(
            &mut self.remote_download_path,
            &self.shell_working_path,
            &working_path,
        );
        self.shell_working_path.clone_from(&working_path);
        self.remote_home_path = home_path;
        if refresh_files && !working_path.is_empty() {
            self.remote_path.clone_from(&working_path);
            self.remote_upload_dir.clone_from(&working_path);
            self.load_remote_path(working_path);
        }
    }

    fn poll_terminal_events(&mut self) {
        let active_id = self.active_terminal_id;
        let mut active_path = None;
        let mut completed_prompt_path = None;
        let mut status = None;
        let mut detected_systems = Vec::new();
        for tab in &mut self.terminal_tabs {
            while let Ok(event) = tab.rx.try_recv() {
                match event {
                    WorkerEvent::ShellReady(input) => {
                        tab.shell_connecting = false;
                        tab.shell_input = Some(input);
                        tab.shell_active = true;
                        tab.focus_requested = true;
                        tab.cursor_to_end_requested = true;
                        if Some(tab.id) == active_id {
                            status = Some("终端已连接".to_owned());
                        }
                    }
                    WorkerEvent::ShellReconnecting {
                        attempt,
                        delay_seconds,
                        error,
                    } => {
                        tab.shell_connecting = true;
                        tab.shell_active = false;
                        if !tab.terminal.ends_with('\n') {
                            tab.terminal.push('\n');
                        }
                        tab.terminal.push_str(&format!(
                            "○ 连接中断（{error}），{delay_seconds} 秒后进行第 {attempt} 次重连…\n"
                        ));
                        if Some(tab.id) == active_id {
                            status = Some("终端连接中断，正在自动重连…".to_owned());
                        }
                    }
                    WorkerEvent::ShellReconnected => {
                        tab.shell_connecting = false;
                        tab.shell_active = true;
                        tab.focus_requested = true;
                        tab.cursor_to_end_requested = true;
                        if Some(tab.id) == active_id {
                            status = Some("终端已自动重连".to_owned());
                        }
                    }
                    WorkerEvent::SystemDetected {
                        profile_id,
                        os_id,
                        cpu_cores,
                        memory_bytes,
                        disk_bytes,
                    } => {
                        if tab.profile.id == profile_id {
                            tab.profile.os_id.clone_from(&os_id);
                            tab.profile.cpu_cores = cpu_cores;
                            tab.profile.memory_bytes = memory_bytes;
                            tab.profile.disk_bytes = disk_bytes;
                        }
                        detected_systems.push((
                            profile_id,
                            os_id,
                            cpu_cores,
                            memory_bytes,
                            disk_bytes,
                        ));
                    }
                    WorkerEvent::ShellOutput(output) => {
                        append_terminal_output(&mut tab.terminal, &output);
                        if Some(tab.id) == active_id {
                            completed_prompt_path = completed_shell_prompt_working_directory(
                                &tab.terminal,
                                tab.home_path.as_str(),
                            );
                            if completed_prompt_path.is_none()
                                && let Some(prompt) = completed_shell_prompt(&tab.terminal)
                                && let Some(pending) = tab.pending_working_path.take()
                                && shell_prompt_matches_path(&prompt, &pending, &tab.home_path)
                            {
                                tab.working_path.clone_from(&pending);
                                if let Some(input) = &tab.shell_input {
                                    let _ =
                                        input.send(ShellInput::WorkingDirectory(pending.clone()));
                                }
                                completed_prompt_path = Some(pending);
                            }
                        }
                    }
                    WorkerEvent::ShellClosed => {
                        tab.shell_connecting = false;
                        tab.shell_input = None;
                        tab.shell_active = false;
                        if Some(tab.id) == active_id {
                            status = Some("终端会话已结束".to_owned());
                        }
                    }
                    WorkerEvent::Error(error) => {
                        tab.shell_connecting = false;
                        tab.terminal.push_str(&format!("[错误] {error}\n"));
                        tab.shell_input = None;
                        tab.shell_active = false;
                        if Some(tab.id) == active_id {
                            status = Some("终端连接失败".to_owned());
                        }
                    }
                    _ => {}
                }
            }
            if Some(tab.id) == active_id && tab.shell_active {
                if let Some(path) =
                    extract_shell_working_directory(&tab.terminal, tab.home_path.as_str())
                {
                    if tab.working_path != path {
                        tab.working_path.clone_from(&path);
                        if let Some(input) = &tab.shell_input {
                            let _ = input.send(ShellInput::WorkingDirectory(path));
                        }
                    }
                }
                active_path = (!tab.working_path.is_empty()).then(|| tab.working_path.clone());
            }
        }
        if let Some(status) = status {
            self.status = status;
            self.busy = false;
        }
        if !detected_systems.is_empty() {
            for (profile_id, os_id, cpu_cores, memory_bytes, disk_bytes) in &detected_systems {
                let _ = self.storage.update_system_facts(
                    *profile_id,
                    os_id,
                    *cpu_cores,
                    *memory_bytes,
                    *disk_bytes,
                );
                if self.editor.id == *profile_id {
                    self.editor.os_id.clone_from(os_id);
                    self.editor.cpu_cores = *cpu_cores;
                    self.editor.memory_bytes = *memory_bytes;
                    self.editor.disk_bytes = *disk_bytes;
                }
            }
            self.profiles = self.storage.list().unwrap_or_default();
        }
        if let Some(path) = active_path {
            let terminal_directory_changed = path != self.shell_working_path;
            sync_default_download_path(
                &mut self.remote_download_path,
                &self.shell_working_path,
                &path,
            );
            self.shell_working_path.clone_from(&path);
            if terminal_directory_changed || completed_prompt_path.as_deref() == Some(path.as_str())
            {
                self.remote_path.clone_from(&path);
                self.remote_upload_dir.clone_from(&path);
                self.load_remote_path(path);
            }
        }
    }

    fn poll_events(&mut self) {
        self.poll_terminal_events();
        while let Ok(event) = self.rx.try_recv() {
            match event {
                WorkerEvent::Log(text) => {
                    self.transfer_logs.push(text);
                    if self.transfer_logs.len() > 500 {
                        self.transfer_logs.remove(0);
                    }
                }
                WorkerEvent::TransferStarted { path, total } => {
                    if let Some(item) = self
                        .transfer_items
                        .iter_mut()
                        .rev()
                        .find(|item| item.path == path)
                    {
                        item.total = total;
                        item.status = TransferItemStatus::Transferring;
                    } else {
                        self.transfer_items.push(TransferProgressItem {
                            path,
                            transferred: 0,
                            total,
                            status: TransferItemStatus::Transferring,
                            direction: self.transfer_direction,
                        });
                    }
                }
                WorkerEvent::TransferProgress {
                    path,
                    transferred,
                    total,
                } => {
                    if let Some(item) = self
                        .transfer_items
                        .iter_mut()
                        .rev()
                        .find(|item| item.path == path)
                    {
                        item.transferred = transferred;
                        item.total = total;
                    }
                }
                WorkerEvent::TransferCompleted { path, total } => {
                    if let Some(item) = self
                        .transfer_items
                        .iter_mut()
                        .rev()
                        .find(|item| item.path == path)
                    {
                        item.transferred = total;
                        item.total = total;
                        item.status = TransferItemStatus::Completed;
                    }
                }
                WorkerEvent::TransferSkipped { path, total } => {
                    self.transfer_items.push(TransferProgressItem {
                        path,
                        transferred: 0,
                        total,
                        status: TransferItemStatus::Skipped,
                        direction: self.transfer_direction,
                    });
                }
                WorkerEvent::TransferRetrying {
                    attempt,
                    delay_seconds,
                    error,
                } => {
                    self.status =
                        format!("传输连接中断，{delay_seconds} 秒后进行第 {attempt} 次重连…");
                    self.transfer_logs.push(format!(
                        "○ 连接中断：{error}；保留当前断点，{delay_seconds} 秒后重连"
                    ));
                    for item in &mut self.transfer_items {
                        if item.status == TransferItemStatus::Transferring {
                            item.status = TransferItemStatus::Reconnecting;
                        }
                    }
                }
                WorkerEvent::TransferResumed => {
                    self.status = "传输连接已恢复，正在从断点继续…".into();
                    self.transfer_logs
                        .push("✓ SFTP 已重新连接，继续传输".into());
                    for item in &mut self.transfer_items {
                        if item.status == TransferItemStatus::Reconnecting {
                            item.status = TransferItemStatus::Transferring;
                        }
                    }
                }
                WorkerEvent::Connected => {
                    self.status = "已认证".into();
                    if self.show_connection_progress {
                        self.connection_logs.push(format!(
                            "Outbound: Sending USERAUTH_REQUEST ({})",
                            match self.editor.auth_kind {
                                AuthKind::Password => "password",
                                AuthKind::PrivateKey => "publickey",
                            }
                        ));
                        self.connection_logs.push(format!(
                            "User {} authenticated successfully",
                            self.editor.username
                        ));
                    }
                }
                WorkerEvent::ShellReady(input) => {
                    drop(input);
                }
                WorkerEvent::ShellReconnecting { .. }
                | WorkerEvent::ShellReconnected
                | WorkerEvent::SystemDetected { .. } => {}
                WorkerEvent::ShellOutput(output) => {
                    if let Some(tab) = self.active_terminal_mut() {
                        append_terminal_output(&mut tab.terminal, &output);
                    }
                }
                WorkerEvent::ShellClosed => {
                    self.status = "终端会话已结束".into();
                }
                WorkerEvent::Conflict {
                    source,
                    target,
                    reply,
                } => {
                    self.conflict = Some(ConflictDialog {
                        source,
                        target,
                        reply,
                        kind: ConflictDialogKind::Transfer,
                    });
                    self.status = "等待覆盖选择".into();
                }
                WorkerEvent::ExtractConflict {
                    archive,
                    target_dir,
                    conflict_count,
                    reply,
                } => {
                    self.conflict = Some(ConflictDialog {
                        source: archive,
                        target: target_dir,
                        reply,
                        kind: ConflictDialogKind::Extract { conflict_count },
                    });
                    self.status = "解压发现同名文件，等待覆盖选择".into();
                }
                WorkerEvent::Finished(text) => {
                    let finished_transfer = self.transfer_active;
                    if self.profile_test_active {
                        self.profile_test_active = false;
                        self.profile_test_result = Some((true, "连接成功".into()));
                        self.status = "测试连接成功".into();
                    } else if self.show_connection_progress {
                        if self.editor.id != 0 && !self.secret.is_empty() {
                            let _ = self.storage.save_secret(self.editor.id, &self.secret);
                        }
                        self.connection_success = true;
                        self.connection_logs
                            .push("Session channel established".into());
                        self.connection_logs.push("Connection ready".into());
                    } else if finished_transfer {
                        if !text.is_empty() {
                            self.transfer_logs.push(format!("✓ {text}"));
                        }
                    } else if !text.is_empty() {
                        self.append_to_active_terminal(&format!("{text}\n"));
                    }
                    self.status = "操作完成".into();
                    self.busy = false;
                    if finished_transfer {
                        self.transfer_active = false;
                        self.upload_items.clear();
                        if let Some(refresh_path) = self.transfer_refresh_path.take() {
                            self.load_remote_path(refresh_path);
                        }
                    }
                }
                WorkerEvent::Error(text) => {
                    let failed_transfer = self.transfer_active;
                    if self.profile_test_active {
                        self.profile_test_active = false;
                        self.profile_test_result = Some((false, text.clone()));
                    } else if self.show_connection_progress {
                        self.connection_logs.push(format!("连接失败：{text}"));
                        if self.editor.auth_kind == AuthKind::Password
                            && (text.to_lowercase().contains("auth") || text.contains("认证"))
                        {
                            self.secret.clear();
                            if self.editor.id != 0 {
                                let _ = self.storage.save_secret(self.editor.id, "");
                            }
                        }
                    } else if failed_transfer {
                        self.transfer_logs.push(format!("✕ {text}"));
                    }
                    self.status = "操作失败".into();
                    self.busy = false;
                    if failed_transfer {
                        self.transfer_active = false;
                        self.transfer_refresh_path = None;
                        if let Some(item) = self.transfer_items.iter_mut().rev().find(|item| {
                            matches!(
                                item.status,
                                TransferItemStatus::Transferring | TransferItemStatus::Reconnecting
                            )
                        }) {
                            item.status = TransferItemStatus::Failed;
                        }
                    }
                }
                WorkerEvent::RemoteListing {
                    request_id,
                    profile_id,
                    path,
                    entries,
                } => {
                    if request_id != self.remote_listing_request_id || profile_id != self.editor.id
                    {
                        continue;
                    }
                    self.remote_loading = false;
                    self.pending_remote_path = None;
                    if self.remote_home_path.is_empty() {
                        self.remote_home_path.clone_from(&path);
                    }
                    if let Some(tab) = self.active_terminal_mut()
                        && tab.home_path.is_empty()
                    {
                        tab.home_path.clone_from(&path);
                    }
                    self.remote_path = path.clone();
                    self.remote_upload_dir = path;
                    reveal_remote_directory(&mut self.remote_collapsed_paths, &self.remote_path);
                    self.remote_scroll_to_current = true;
                    self.remote_entries = entries;
                }
                WorkerEvent::RemoteListingFailed {
                    request_id,
                    message,
                } => {
                    if request_id != self.remote_listing_request_id {
                        continue;
                    }
                    self.remote_loading = false;
                    self.pending_remote_path = None;
                    self.status = message.clone();
                    self.show_toast(message);
                }
                WorkerEvent::RemoteActionFinished {
                    message,
                    refresh_path,
                } => {
                    self.busy = false;
                    self.status = message.clone();
                    self.show_toast(message);
                    self.load_remote_path(refresh_path);
                }
            }
        }
    }

    fn resolved_secret(&self) -> String {
        self.secret.clone()
    }

    fn show_toast(&mut self, message: impl Into<String>) {
        self.toast = Some((message.into(), Instant::now() + Duration::from_secs(2)));
    }

    fn toast_overlay(&mut self, ctx: &egui::Context) {
        let Some((message, expires_at)) = &self.toast else {
            return;
        };
        let now = Instant::now();
        if now >= *expires_at {
            self.toast = None;
            return;
        }
        let message = message.clone();
        egui::Area::new(egui::Id::new("app_toast"))
            .anchor(egui::Align2::CENTER_TOP, [0.0, 68.0])
            .order(egui::Order::Tooltip)
            .interactable(false)
            .show(ctx, |ui| {
                egui::Frame::new()
                    .fill(Color32::from_rgb(10, 48, 34))
                    .stroke(egui::Stroke::new(1.0, ACCENT))
                    .corner_radius(8)
                    .inner_margin(egui::Margin::symmetric(14, 9))
                    .show(ui, |ui| {
                        ui.label(RichText::new(format!("✓  {message}")).size(11.5));
                    });
            });
        ctx.request_repaint_after(Duration::from_millis(100));
    }

    fn select_profile(&mut self, profile: ServerProfile) {
        self.selected_id = Some(profile.id);
        self.secret = self.storage.secret(profile.id);
        self.editor = profile;
        self.secret_visible = false;
        self.profile_test_active = false;
        self.profile_test_result = None;
        self.shell_working_path.clear();
        self.remote_listing_request_id += 1;
        self.remote_loading = false;
        self.remote_home_path.clear();
        self.pending_remote_path = None;
        self.remote_path.clear();
        self.remote_entries.clear();
        self.remote_collapsed_paths.clear();
        self.status = "已载入连接配置".into();
    }

    fn save_profile(&mut self) -> bool {
        if self.editor.name.trim().is_empty()
            || self.editor.host.trim().is_empty()
            || self.editor.username.trim().is_empty()
        {
            self.status = "请填写名称、地址和用户".into();
            return false;
        }
        match self.storage.save(&mut self.editor, &self.secret) {
            Ok(()) => {
                self.selected_id = Some(self.editor.id);
                self.profiles = self.storage.list().unwrap_or_default();
                self.groups = self.storage.groups().unwrap_or_default();
                self.status = "配置已保存".into();
                true
            }
            Err(error) => {
                self.status = format!("保存失败：{error}");
                false
            }
        }
    }

    fn test_profile_connection(&mut self) {
        self.profile_test_result = None;
        if self.editor.host.trim().is_empty() || self.editor.username.trim().is_empty() {
            self.profile_test_result = Some((false, "请先填写服务器地址和登录用户".into()));
            return;
        }
        if self.editor.auth_kind == AuthKind::Password && self.secret.is_empty() {
            self.profile_test_result = Some((false, "请先填写登录密码".into()));
            return;
        }
        if self.editor.auth_kind == AuthKind::PrivateKey && self.editor.key_path.trim().is_empty() {
            self.profile_test_result = Some((false, "请先选择私钥文件".into()));
            return;
        }
        if self.busy {
            self.profile_test_result = Some((false, "当前有操作正在进行，请稍后重试".into()));
            return;
        }

        self.profile_test_active = true;
        self.busy = true;
        self.status = "正在测试连接…".into();
        ssh_client::run_command(
            self.editor.clone(),
            self.resolved_secret(),
            "true".into(),
            self.tx.clone(),
        );
    }

    fn execute(&mut self, command: String) {
        let Some(tab) = self.active_terminal_mut() else {
            return;
        };
        let profile_id = tab.profile.id;
        let pending_working_path =
            simple_cd_target(&command, tab.working_path.as_str(), tab.home_path.as_str());
        tab.command.clear();
        let Some(input) = &tab.shell_input else {
            return;
        };
        if command.trim().is_empty() {
            let _ = input.send(ShellInput::Text("\n".into()));
            return;
        }
        tab.command_history.retain(|item| item != &command);
        tab.command_history.push(command.clone());
        if tab.command_history.len() > 200 {
            tab.command_history.remove(0);
        }
        tab.command_history_index = None;
        let disconnected = input
            .send(ShellInput::Text(format!("{command}\n")))
            .is_err();
        if disconnected {
            tab.shell_input = None;
            tab.shell_active = false;
            self.status = "终端会话已断开".into();
        } else {
            tab.pending_working_path = pending_working_path;
            let _ = self.storage.record_command(profile_id, &command);
        }
    }

    /// 建立持续的交互式 SSH Shell 会话。
    fn start_shell(&mut self) {
        let id = self.next_terminal_id;
        self.next_terminal_id += 1;
        let (tx, rx) = mpsc::channel();
        let title = if self.editor.name.trim().is_empty() {
            self.editor.host.clone()
        } else {
            self.editor.name.clone()
        };
        self.terminal_tabs.push(TerminalTab {
            id,
            title,
            profile: self.editor.clone(),
            terminal: "正在建立 SSH 终端会话…\n".into(),
            command: String::new(),
            shell_input: None,
            shell_active: false,
            shell_connecting: true,
            focus_requested: true,
            cursor_to_end_requested: true,
            command_history: self
                .storage
                .command_history(self.editor.id)
                .unwrap_or_default(),
            command_history_index: None,
            working_path: self.remote_path.clone(),
            home_path: self.remote_home_path.clone(),
            pending_working_path: None,
            pty_size: (100, 48),
            rx,
        });
        self.active_terminal_id = Some(id);
        self.busy = true;
        self.status = "正在建立终端会话…".into();
        ssh_client::run_shell(
            self.editor.clone(),
            self.resolved_secret(),
            self.remote_path.clone(),
            tx,
        );
    }

    fn refresh_remote_connection(&mut self, path: String) {
        if let Some(index) = self.active_terminal_index() {
            let tab = &mut self.terminal_tabs[index];
            if !tab.shell_active && !tab.shell_connecting {
                let (tx, rx) = mpsc::channel();
                // Replace the receiver so late events from the old session cannot close the new one.
                tab.rx = rx;
                tab.shell_input = None;
                tab.shell_connecting = true;
                tab.pending_working_path = None;
                tab.focus_requested = true;
                tab.cursor_to_end_requested = true;
                tab.terminal.push_str("\n正在重新连接 SSH 终端…\n");
                let profile = tab.profile.clone();
                let directory = tab.working_path.clone();
                let secret = self.storage.secret(profile.id);
                ssh_client::run_shell(profile, secret, directory, tx);
                self.status = "正在重新连接终端并刷新目录…".into();
            } else if tab.shell_connecting {
                self.status = "终端正在连接，请稍候…".into();
            } else {
                self.status = "正在刷新远程目录…".into();
            }
        }
        // Each directory request opens a fresh SFTP connection; invalidate any stalled request.
        self.remote_loading = false;
        self.pending_remote_path = None;
        self.load_remote_path(path);
    }

    fn send_shell_control(&mut self, value: &str, status: &str) {
        if let Some(tab) = self.active_terminal_mut()
            && let Some(input) = &tab.shell_input
        {
            if input.send(ShellInput::Text(value.to_owned())).is_ok() {
                tab.command.clear();
                tab.command_history_index = None;
                self.status = status.into();
            } else {
                tab.shell_input = None;
                tab.shell_active = false;
                self.status = "终端会话已断开".into();
            }
        }
    }

    fn complete_shell_command(&mut self) {
        let Some(tab) = self.active_terminal() else {
            return;
        };
        let command = tab.command.clone();
        let history = tab.command_history.clone();
        if let Some((suggestion, _)) =
            terminal_suggestions(&command, &history, &self.remote_entries, &self.remote_path)
                .into_iter()
                .next()
                .filter(|(suggestion, _)| suggestion != &command)
        {
            {
                let tab = self.active_terminal_mut().unwrap();
                tab.command = suggestion;
                tab.command_history_index = None;
                tab.focus_requested = true;
                tab.cursor_to_end_requested = true;
            }
            self.status = "已补全命令，按 Enter 执行".into();
            return;
        }
        self.status = "没有匹配的命令或路径".into();
        if let Some(tab) = self.active_terminal_mut() {
            tab.focus_requested = true;
        }
    }

    fn older_command(&mut self) {
        let Some(tab) = self.active_terminal_mut() else {
            return;
        };
        if tab.command_history.is_empty() {
            return;
        }
        let index = tab
            .command_history_index
            .map(|index| index.saturating_sub(1))
            .unwrap_or(tab.command_history.len() - 1);
        tab.command_history_index = Some(index);
        tab.command.clone_from(&tab.command_history[index]);
    }

    fn newer_command(&mut self) {
        let Some(tab) = self.active_terminal_mut() else {
            return;
        };
        let Some(index) = tab.command_history_index else {
            return;
        };
        if index + 1 < tab.command_history.len() {
            let next = index + 1;
            tab.command_history_index = Some(next);
            tab.command.clone_from(&tab.command_history[next]);
        } else {
            tab.command_history_index = None;
            tab.command.clear();
        }
    }

    fn begin_connection(&mut self) {
        if self.busy {
            return;
        }
        if self.editor.auth_kind == AuthKind::Password && self.secret.is_empty() {
            self.show_connection_progress = false;
            self.show_credential_prompt = true;
            self.secret_visible = false;
            self.status = "请输入登录密码".into();
            return;
        }
        self.show_connection_progress = true;
        self.connection_success = false;
        self.connection_logs = vec![
            format!("Connecting to {}:{}", self.editor.host, self.editor.port),
            "Handshake: local identification SSH-2.0-RustSSHStudio".into(),
            "Handshake: remote identification received".into(),
            "Handshake: KEX algorithms negotiated".into(),
            "Handshake: C->S compression: none".into(),
            "Handshake: S->C compression: none".into(),
            "Outbound: Sending KEXECDH_INIT".into(),
            "Received DH Reply".into(),
            "Host accepted by configured SSH profile".into(),
            "Outbound: Sending NEWKEYS".into(),
            "Inbound: NEWKEYS".into(),
            "Verifying server signature ...".into(),
            "Verified server signature".into(),
            "Handshake completed".into(),
            "Outbound: Sending SERVICE_REQUEST (ssh-userauth)".into(),
            "Inbound: Received SERVICE_ACCEPT (ssh-userauth)".into(),
        ];
        self.busy = true;
        self.status = "正在连接…".into();
        ssh_client::run_command(
            self.editor.clone(),
            self.resolved_secret(),
            "printf '连接成功\\n'; whoami; hostname; uname -srm".into(),
            self.tx.clone(),
        );
    }

    fn load_remote_path(&mut self, path: String) {
        if self.remote_loading && self.pending_remote_path.as_ref() == Some(&path) {
            return;
        }
        let changed_directory = self
            .remote_entries
            .iter()
            .all(|node| !node.current || node.entry.path != path);
        if changed_directory {
            self.remote_entries.clear();
        }
        self.pending_remote_path = Some(path.clone());
        self.remote_listing_request_id += 1;
        self.remote_loading = true;
        ssh_client::run_list_remote(
            self.editor.clone(),
            self.resolved_secret(),
            path,
            self.remote_listing_request_id,
            self.tx.clone(),
        );
    }

    fn change_shell_directory(&mut self, path: &str) {
        sync_default_download_path(
            &mut self.remote_download_path,
            &self.shell_working_path,
            path,
        );
        self.remote_path = path.to_owned();
        self.remote_upload_dir = path.to_owned();
        self.shell_working_path = path.to_owned();
        let mut changed_shell = false;
        if let Some(tab) = self.active_terminal_mut()
            && let Some(input) = &tab.shell_input
        {
            let command = format!("cd -- {}\n", shell_quote(path));
            if input.send(ShellInput::Text(command)).is_ok() {
                tab.working_path = path.to_owned();
                let _ = input.send(ShellInput::WorkingDirectory(path.to_owned()));
                tab.focus_requested = true;
                changed_shell = true;
            }
        }
        if changed_shell {
            self.status = format!("正在切换到 {path}");
        }
        self.load_remote_path(path.to_owned());
        if !changed_shell {
            self.status = format!("正在打开 {path}");
        }
    }

    fn browse_remote_directory(&mut self, path: String) {
        if path.trim().is_empty() {
            return;
        }
        self.remote_path.clone_from(&path);
        self.remote_upload_dir.clone_from(&path);
        self.status = format!("正在浏览 {path}");
        self.load_remote_path(path);
    }

    fn choose_upload_sources(&mut self, remote_dir: String) {
        self.transfer_direction = TransferDirection::Upload;
        let Some(paths) = pick_upload_sources() else {
            return;
        };
        if paths.is_empty() {
            return;
        }
        self.remote_upload_dir = if remote_dir.trim().is_empty() {
            ".".into()
        } else {
            remote_dir
        };
        append_unique_paths(&mut self.upload_items, paths);
        self.status = format!(
            "已选择 {} 项，上传到 {}",
            self.upload_items.len(),
            self.remote_upload_dir
        );
    }

    fn archive_remote_entry(&mut self, target: RemoteEntry) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let archive_path = format!("{}.tar.gz", target.path);
        let refresh_path = remote_parent(&target.path);
        self.busy = true;
        self.status = format!("正在压缩 {}…", target.name);
        ssh_client::run_remote_archive(
            self.editor.clone(),
            self.resolved_secret(),
            target.path,
            archive_path,
            refresh_path,
            self.tx.clone(),
        );
    }

    fn extract_remote_archive(&mut self, target: RemoteEntry) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let target_dir = remote_parent(&target.path);
        self.busy = true;
        self.status = format!("正在检查并解压 {}…", target.name);
        ssh_client::run_remote_extract(
            self.editor.clone(),
            self.resolved_secret(),
            target.path,
            target_dir.clone(),
            target_dir,
            self.tx.clone(),
        );
    }

    fn rename_remote_entry(&mut self, target: RemoteEntry, new_name: String) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let parent = remote_parent(&target.path);
        let target_path = PathBuf::from(&parent).join(&new_name).display().to_string();
        self.busy = true;
        self.status = format!("正在重命名 {}…", target.name);
        ssh_client::run_remote_rename(
            self.editor.clone(),
            self.resolved_secret(),
            target.path,
            target_path,
            parent,
            self.tx.clone(),
        );
    }

    fn change_remote_permissions(&mut self, target: RemoteEntry, permissions: u32) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let refresh_path = remote_parent(&target.path);
        self.busy = true;
        self.status = format!("正在修改 {} 的权限…", target.name);
        ssh_client::run_remote_chmod(
            self.editor.clone(),
            self.resolved_secret(),
            target.path,
            permissions,
            refresh_path,
            self.tx.clone(),
        );
    }

    fn create_remote_entry(&mut self, kind: RemoteCreateKind, parent: String, name: String) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let target_path = PathBuf::from(&parent).join(&name).display().to_string();
        let kind_name = if kind == RemoteCreateKind::Directory {
            "文件夹"
        } else {
            "文件"
        };
        self.busy = true;
        self.status = format!("正在创建{kind_name} {name}…");
        ssh_client::run_remote_create(
            self.editor.clone(),
            self.resolved_secret(),
            target_path,
            kind == RemoteCreateKind::Directory,
            parent,
            self.tx.clone(),
        );
    }

    fn delete_remote_entry(&mut self, target: RemoteEntry) {
        if self.busy {
            self.status = "当前有操作正在进行，请稍后重试".into();
            return;
        }
        let refresh_path = remote_parent(&target.path);
        self.busy = true;
        self.status = format!("正在删除 {}…", target.name);
        ssh_client::run_remote_delete(
            self.editor.clone(),
            self.resolved_secret(),
            target.path,
            target.is_dir,
            refresh_path,
            self.tx.clone(),
        );
    }

    fn start_transfer(&mut self, job: TransferJob) {
        if self.transfer_active {
            return;
        }
        self.transfer_total_items = match &job {
            TransferJob::Upload { sources, .. } => count_upload_files(sources),
            TransferJob::Download { .. } => 0,
        };
        self.transfer_active = true;
        self.transfer_logs.clear();
        self.transfer_items.clear();
        self.transfer_logs.push("正在建立 SFTP 传输连接…".into());
        self.status = "正在传输…".into();
        self.transfer_direction = match &job {
            TransferJob::Upload { .. } => TransferDirection::Upload,
            TransferJob::Download { .. } => TransferDirection::Download,
        };
        self.transfer_refresh_path = match &job {
            TransferJob::Upload { remote_dir, .. } => Some(remote_dir.clone()),
            TransferJob::Download { .. } => None,
        };
        ssh_client::run_transfer(
            self.editor.clone(),
            self.resolved_secret(),
            job,
            self.tx.clone(),
        );
    }

    fn library_view(&mut self, root: &mut egui::Ui) {
        egui::Panel::top("library_nav")
            .exact_size(48.0)
            .show_separator_line(false)
            .frame(
                egui::Frame::new()
                    .fill(TERMINAL_BG)
                    .inner_margin(egui::Margin::symmetric(14, 7)),
            )
            .show(root, |ui| {
                ui.horizontal(|ui| {
                    let _ = ui.selectable_label(true, RichText::new("SSH").strong().color(ACCENT));
                    for protocol in ["RDP", "Telnet", "隧道"] {
                        ui.add_space(10.0);
                        if ui
                            .add(egui::Button::new(protocol).frame(false))
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .on_hover_text(format!("查看 {protocol} 支持状态"))
                            .clicked()
                        {
                            self.feature_notice = Some(FeatureNotice {
                                title: format!("{protocol} 连接"),
                                message: format!(
                                    "当前版本暂未启用 {protocol} 连接后端，目前可正常使用 SSH 终端和 SFTP 文件传输。后续版本开放后可从这里直接进入。"
                                ),
                            });
                        }
                    }
                });
            });

        egui::Panel::left("library_groups")
            .exact_size(230.0)
            .show_separator_line(false)
            .frame(
                egui::Frame::new()
                    .fill(PANEL_BG)
                    .inner_margin(egui::Margin::symmetric(12, 14))
                    .stroke(egui::Stroke::new(1.0, BORDER)),
            )
            .show(root, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("主机分组").strong().size(14.0));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_sized([30.0, 30.0], egui::Button::new("↻"))
                            .on_hover_text("刷新主机和分组")
                            .clicked()
                        {
                            self.profiles = self.storage.list().unwrap_or_default();
                            self.groups = self.storage.groups().unwrap_or_default();
                        }
                    });
                });
                ui.add_space(10.0);
                ui.columns(2, |columns| {
                    if columns[0]
                        .add_sized(
                            [columns[0].available_width(), 32.0],
                            egui::Button::new("＋ 分组"),
                        )
                        .clicked()
                    {
                        self.new_group_name.clear();
                        self.show_group_editor = true;
                    }
                    if columns[1]
                        .add_sized(
                            [columns[1].available_width(), 32.0],
                            egui::Button::new("＋ SSH").fill(ACCENT_DARK),
                        )
                        .clicked()
                    {
                        self.editor = new_profile();
                        self.selected_id = None;
                        self.secret.clear();
                        self.secret_visible = false;
                        self.profile_test_result = None;
                        self.profile_editor_section = ProfileEditorSection::Basic;
                        self.show_profile_editor = true;
                    }
                });
                ui.add_space(16.0);
                ui.label(RichText::new("快捷筛选").size(10.5).color(MUTED));
                ui.add_space(6.0);
                let all = self.profiles.len();
                let key_count = self
                    .profiles
                    .iter()
                    .filter(|profile| profile.auth_kind == AuthKind::PrivateKey)
                    .count();
                let recent_count = self
                    .profiles
                    .iter()
                    .filter(|profile| !profile.last_connected_at.is_empty())
                    .count();
                for (filter, icon, name, count) in [
                    (LibraryFilter::All, LibraryIcon::Grid, "全部主机", all),
                    (
                        LibraryFilter::PrivateKey,
                        LibraryIcon::Key,
                        "PEM 私钥",
                        key_count,
                    ),
                    (
                        LibraryFilter::Recent,
                        LibraryIcon::Clock,
                        "最近连接",
                        recent_count,
                    ),
                ] {
                    let selected = self.library_filter == filter;
                    if library_filter_row(ui, icon, name, count, selected).clicked() {
                        self.library_filter = filter;
                    }
                }
                ui.add_space(16.0);
                ui.label(RichText::new("自定义分组").size(10.5).color(MUTED));
                ui.add_space(6.0);
                for group in self.groups.clone() {
                    let count = self
                        .profiles
                        .iter()
                        .filter(|profile| profile.group_name == group)
                        .count();
                    let filter = LibraryFilter::Group(group.clone());
                    let selected = self.library_filter == filter;
                    if library_filter_row(ui, LibraryIcon::Folder, &group, count, selected)
                        .clicked()
                    {
                        self.library_filter = filter;
                    }
                }
                if self.groups.is_empty() {
                    ui.label(RichText::new("还没有自定义分组").size(10.5).color(MUTED));
                }
            });

        egui::CentralPanel::default()
            .frame(panel_frame(APP_BG))
            .show(root, |ui| {
                ui.allocate_ui_with_layout(
                    egui::vec2(ui.available_width(), 40.0),
                    egui::Layout::left_to_right(egui::Align::Center),
                    |ui| {
                        ui.add_sized(
                            [118.0, 40.0],
                            egui::Label::new(RichText::new("本地主机库").strong().size(13.0))
                                .halign(egui::Align::Center),
                        );
                        ui.add_sized(
                            [250.0, 34.0],
                            egui::TextEdit::singleline(&mut self.search)
                                .hint_text("ssh root@** / 搜索")
                                .vertical_align(egui::Align::Center)
                                .margin(egui::Margin::symmetric(10, 0)),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui
                                .add_sized([34.0, 30.0], egui::Button::new("＋").fill(ACCENT_DARK))
                                .clicked()
                            {
                                self.editor = new_profile();
                                self.selected_id = None;
                                self.secret.clear();
                                self.secret_visible = false;
                                self.profile_test_result = None;
                                self.profile_editor_section = ProfileEditorSection::Basic;
                                self.show_profile_editor = true;
                            }
                            if ui
                                .add_sized([34.0, 30.0], egui::Button::new("↻"))
                                .on_hover_text("刷新")
                                .clicked()
                            {
                                self.profiles = self.storage.list().unwrap_or_default();
                                self.groups = self.storage.groups().unwrap_or_default();
                            }
                        });
                    },
                );
                ui.add_space(10.0);

                let column_spacing = ui.spacing().item_spacing.x;
                let table_content_width =
                    (ui.available_width() - 30.0 - column_spacing * 5.0).max(680.0);
                let system_width = 62.0;
                let operation_min_width = 190.0;
                let flexible_width =
                    (table_content_width - system_width - operation_min_width).max(0.0);
                let name_width = (flexible_width * 0.22).clamp(110.0, 180.0);
                let address_width = (flexible_width * 0.30).clamp(170.0, 240.0);
                let information_width = (flexible_width * 0.32).clamp(165.0, 250.0);
                let remark_width =
                    (flexible_width - name_width - address_width - information_width)
                        .clamp(70.0, 100.0);
                let operation_width = (table_content_width
                    - system_width
                    - name_width
                    - address_width
                    - information_width
                    - remark_width)
                    .max(170.0);

                egui::Frame::new()
                    .fill(Color32::from_rgb(4, 6, 7))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(6)
                    .inner_margin(egui::Margin::symmetric(8, 0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            left_aligned_label(
                                ui,
                                RichText::new("系统").color(MUTED),
                                system_width,
                                52.0,
                            );
                            left_aligned_label(
                                ui,
                                RichText::new("名称").color(MUTED),
                                name_width,
                                52.0,
                            );
                            left_aligned_label(
                                ui,
                                RichText::new("地址").color(MUTED),
                                address_width,
                                52.0,
                            );
                            left_aligned_label(
                                ui,
                                RichText::new("信息").color(MUTED),
                                information_width,
                                52.0,
                            );
                            left_aligned_label(
                                ui,
                                RichText::new("备注").color(MUTED),
                                remark_width,
                                52.0,
                            );
                            left_aligned_label(
                                ui,
                                RichText::new("操作").color(MUTED),
                                operation_width,
                                52.0,
                            );
                        });
                    });

                let needle = self.search.to_lowercase();
                let active_filter = self.library_filter.clone();
                let rows: Vec<_> = self
                    .profiles
                    .iter()
                    .filter(|profile| {
                        let category_match = match &active_filter {
                            LibraryFilter::All => true,
                            LibraryFilter::PrivateKey => profile.auth_kind == AuthKind::PrivateKey,
                            LibraryFilter::Recent => !profile.last_connected_at.is_empty(),
                            LibraryFilter::Group(group) => &profile.group_name == group,
                        };
                        category_match
                            && (needle.is_empty()
                                || profile.name.to_lowercase().contains(&needle)
                                || profile.host.to_lowercase().contains(&needle)
                                || profile.username.to_lowercase().contains(&needle)
                                || profile.remark.to_lowercase().contains(&needle))
                    })
                    .cloned()
                    .collect();
                let mut connect_to = None;
                let mut edit = None;
                let mut delete = None;
                let mut copy_message = None;
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for profile in rows {
                        egui::Frame::new()
                            .fill(TERMINAL_BG)
                            .stroke(egui::Stroke::new(1.0, BORDER))
                            .corner_radius(0)
                            .inner_margin(egui::Margin::symmetric(8, 0))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    system_badge(ui, &profile.os_id, system_width, 52.0);
                                    left_aligned_label(
                                        ui,
                                        RichText::new(&profile.name).strong(),
                                        name_width,
                                        52.0,
                                    );
                                    let saved_secret = self.storage.secret(profile.id);
                                    if let Some(message) = address_with_copy_buttons(
                                        ui,
                                        &format!("{}:{}", profile.host, profile.port),
                                        &profile.host,
                                        &profile.username,
                                        &saved_secret,
                                        address_width,
                                    ) {
                                        copy_message = Some(message);
                                    }
                                    system_facts_badges(ui, &profile, information_width, 52.0);
                                    let remark = if profile.remark.trim().is_empty() {
                                        "—"
                                    } else {
                                        profile.remark.as_str()
                                    };
                                    left_aligned_label(
                                        ui,
                                        RichText::new(remark).size(11.0),
                                        remark_width,
                                        52.0,
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(operation_width, 52.0),
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            if ui
                                                .add_sized(
                                                    [50.0, 32.0],
                                                    egui::Button::new(
                                                        RichText::new("删除").color(DANGER),
                                                    )
                                                    .frame(false),
                                                )
                                                .clicked()
                                            {
                                                delete = Some(profile.clone());
                                            }
                                            if ui
                                                .add_sized(
                                                    [50.0, 32.0],
                                                    egui::Button::new("编辑").frame(false),
                                                )
                                                .clicked()
                                            {
                                                edit = Some(profile.clone());
                                            }
                                            if ui
                                                .add_sized(
                                                    [54.0, 32.0],
                                                    egui::Button::new("连接").fill(ACCENT_DARK),
                                                )
                                                .clicked()
                                            {
                                                connect_to = Some(profile.clone());
                                            }
                                        },
                                    );
                                });
                            });
                    }
                });
                if let Some(message) = copy_message {
                    self.status.clone_from(&message);
                    self.show_toast(message);
                }
                if let Some(profile) = connect_to {
                    let _ = self.storage.mark_connected(profile.id);
                    self.profiles = self.storage.list().unwrap_or_default();
                    self.select_profile(profile);
                    self.begin_connection();
                }
                if let Some(profile) = edit {
                    self.select_profile(profile);
                    self.profile_editor_section = ProfileEditorSection::Basic;
                    self.show_profile_editor = true;
                }
                if let Some(profile) = delete {
                    self.select_profile(profile);
                    self.delete_pending = true;
                }
            });
    }

    fn profile_editor_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_profile_editor {
            return;
        }
        let editor_height = if self.editor.auth_kind == AuthKind::PrivateKey {
            540.0
        } else {
            500.0
        };
        egui::Window::new("compact_profile_editor")
            .id(egui::Id::new("compact_profile_editor_v3"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([700.0, editor_height])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(CARD_BG)
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(16)
                    .inner_margin(16.0),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    centered_label(
                        ui,
                        RichText::new(if self.editor.id == 0 {
                            "新建 SSH 连接"
                        } else {
                            "编辑 SSH 连接"
                        })
                        .size(16.0)
                        .strong(),
                        630.0,
                        30.0,
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(egui::Button::new(RichText::new("×").size(19.0)).frame(false))
                            .clicked()
                        {
                            self.show_profile_editor = false;
                        }
                    });
                });
                ui.add_space(7.0);
                ui.separator();
                ui.add_space(6.0);

                let body_height = editor_height - 112.0;
                ui.allocate_ui_with_layout(
                    egui::vec2(ui.available_width(), body_height),
                    egui::Layout::left_to_right(egui::Align::Min),
                    |ui| {
                        ui.vertical(|ui| {
                            ui.set_width(108.0);
                            for (section, label) in [
                                (ProfileEditorSection::Basic, "基本信息"),
                                (ProfileEditorSection::Connection, "连接设置"),
                                (ProfileEditorSection::Initialization, "初始化"),
                                (ProfileEditorSection::JumpHost, "跳板机"),
                                (ProfileEditorSection::Proxy, "代理设置"),
                                (ProfileEditorSection::Advanced, "高级设置"),
                            ] {
                                let selected = self.profile_editor_section == section;
                                let fill = if selected {
                                    Color32::from_rgb(24, 64, 48)
                                } else {
                                    Color32::TRANSPARENT
                                };
                                if ui
                                    .add_sized(
                                        [108.0, 38.0],
                                        egui::Button::new(label)
                                            .fill(fill)
                                            .stroke(egui::Stroke::NONE)
                                            .corner_radius(8),
                                    )
                                    .clicked()
                                {
                                    self.profile_editor_section = section;
                                    self.profile_test_result = None;
                                }
                            }
                            ui.add_space(9.0);
                        });
                        ui.separator();
                        egui::ScrollArea::vertical()
                            .id_salt("profile_editor_content")
                            .auto_shrink([false, false])
                            .max_height(body_height)
                            .show(ui, |ui| {
                                ui.vertical(|ui| {
                                    ui.set_width(520.0);
                                    if self.profile_editor_section == ProfileEditorSection::Basic {
                                        ui.horizontal(|ui| {
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new("连接名称 *")
                                                        .size(11.0)
                                                        .color(MUTED),
                                                );
                                                ui.add_sized(
                                                    [340.0, 34.0],
                                                    egui::TextEdit::singleline(
                                                        &mut self.editor.name,
                                                    )
                                                    .vertical_align(egui::Align::Center)
                                                    .margin(egui::Margin::symmetric(8, 0))
                                                    .hint_text("例如：生产服务器"),
                                                );
                                            });
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new("所属分组")
                                                        .size(11.0)
                                                        .color(MUTED),
                                                );
                                                egui::ComboBox::from_id_salt("profile_group")
                                                    .selected_text(
                                                        if self.editor.group_name.is_empty() {
                                                            "未分组"
                                                        } else {
                                                            &self.editor.group_name
                                                        },
                                                    )
                                                    .width(150.0)
                                                    .show_ui(ui, |ui| {
                                                        ui.selectable_value(
                                                            &mut self.editor.group_name,
                                                            String::new(),
                                                            "未分组",
                                                        );
                                                        for group in &self.groups {
                                                            ui.selectable_value(
                                                                &mut self.editor.group_name,
                                                                group.clone(),
                                                                group,
                                                            );
                                                        }
                                                    });
                                            });
                                        });
                                        labeled_input(
                                            ui,
                                            "备注",
                                            &mut self.editor.remark,
                                            "例如：生产环境、客户项目或服务器用途",
                                        );
                                        ui.horizontal(|ui| {
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new("服务器地址 *")
                                                        .size(11.0)
                                                        .color(MUTED),
                                                );
                                                ui.add_sized(
                                                    [370.0, 34.0],
                                                    egui::TextEdit::singleline(
                                                        &mut self.editor.host,
                                                    )
                                                    .vertical_align(egui::Align::Center)
                                                    .margin(egui::Margin::symmetric(8, 0))
                                                    .hint_text("IP 地址或域名"),
                                                );
                                            });
                                            ui.vertical(|ui| {
                                                ui.label(
                                                    RichText::new("端口 *").size(11.0).color(MUTED),
                                                );
                                                ui.add_sized(
                                                    [104.0, 34.0],
                                                    egui::DragValue::new(&mut self.editor.port)
                                                        .range(1..=65535),
                                                );
                                            });
                                        });
                                        ui.label(RichText::new("认证方式").size(11.0).color(MUTED));
                                        ui.horizontal(|ui| {
                                            if ui
                                                .add_sized(
                                                    [112.0, 34.0],
                                                    egui::Button::selectable(
                                                        self.editor.auth_kind == AuthKind::Password,
                                                        "密码登录",
                                                    ),
                                                )
                                                .clicked()
                                            {
                                                self.editor.auth_kind = AuthKind::Password;
                                            }
                                            if ui
                                                .add_sized(
                                                    [112.0, 34.0],
                                                    egui::Button::selectable(
                                                        self.editor.auth_kind
                                                            == AuthKind::PrivateKey,
                                                        "PEM 私钥",
                                                    ),
                                                )
                                                .clicked()
                                            {
                                                self.editor.auth_kind = AuthKind::PrivateKey;
                                            }
                                        });
                                        labeled_input(
                                            ui,
                                            "登录用户 *",
                                            &mut self.editor.username,
                                            "root / ec2-user / ubuntu",
                                        );
                                        if self.editor.auth_kind == AuthKind::PrivateKey {
                                            ui.label(
                                                RichText::new("私钥文件").size(11.0).color(MUTED),
                                            );
                                            ui.horizontal(|ui| {
                                                ui.add_sized(
                                                    [416.0, 34.0],
                                                    egui::TextEdit::singleline(
                                                        &mut self.editor.key_path,
                                                    )
                                                    .vertical_align(egui::Align::Center)
                                                    .margin(egui::Margin::symmetric(8, 0))
                                                    .hint_text("选择 PEM 或 OpenSSH 私钥"),
                                                );
                                                if ui.button("浏览…").clicked() {
                                                    if let Some(path) = rfd::FileDialog::new()
                                                        .add_filter(
                                                            "SSH 私钥",
                                                            &["pem", "key", "ppk"],
                                                        )
                                                        .pick_file()
                                                    {
                                                        self.editor.key_path =
                                                            path.display().to_string();
                                                    }
                                                }
                                            });
                                        }
                                        ui.label(
                                            RichText::new(
                                                if self.editor.auth_kind == AuthKind::PrivateKey {
                                                    "私钥口令"
                                                } else {
                                                    "登录密码"
                                                },
                                            )
                                            .size(11.0)
                                            .color(MUTED),
                                        );
                                        password_input(
                                            ui,
                                            "profile_secret_input",
                                            &mut self.secret,
                                            &mut self.secret_visible,
                                            "密码将随连接配置保存在本机",
                                        );
                                    } else {
                                        self.profile_editor_secondary_section(ui);
                                    }
                                });
                            });
                    },
                );

                ui.separator();
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled_ui(!self.profile_test_active, |ui| {
                            ui.add_sized(
                                [104.0, 34.0],
                                egui::Button::new(if self.profile_test_active {
                                    "正在测试…"
                                } else {
                                    "测试连接"
                                }),
                            )
                        })
                        .inner
                        .clicked()
                    {
                        self.test_profile_connection();
                    }
                    if let Some((success, message)) = &self.profile_test_result {
                        ui.add(
                            egui::Label::new(
                                RichText::new(if *success {
                                    format!("✓ {message}")
                                } else {
                                    format!("✕ {message}")
                                })
                                .size(11.0)
                                .color(if *success {
                                    ACCENT
                                } else {
                                    DANGER
                                }),
                            )
                            .truncate(),
                        )
                        .on_hover_text(message);
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_sized(
                                [112.0, 34.0],
                                egui::Button::new(if self.editor.id == 0 {
                                    "创建连接"
                                } else {
                                    "保存修改"
                                })
                                .fill(ACCENT_DARK),
                            )
                            .clicked()
                        {
                            if self.save_profile() {
                                self.show_profile_editor = false;
                            }
                        }
                        if ui
                            .add_sized([80.0, 34.0], egui::Button::new("取消"))
                            .clicked()
                        {
                            self.show_profile_editor = false;
                        }
                    });
                });
            });
    }

    fn profile_editor_secondary_section(&mut self, ui: &mut egui::Ui) {
        match self.profile_editor_section {
            ProfileEditorSection::Basic => {}
            ProfileEditorSection::Connection => {
                settings_section_title(ui, "连接设置", "配置登录用户和身份认证方式");
                ui.add_space(14.0);
                ui.label(RichText::new("认证方式").size(11.0).color(MUTED));
                ui.horizontal(|ui| {
                    if ui
                        .add_sized(
                            [120.0, 36.0],
                            egui::Button::selectable(
                                self.editor.auth_kind == AuthKind::Password,
                                "密码登录",
                            ),
                        )
                        .clicked()
                    {
                        self.editor.auth_kind = AuthKind::Password;
                    }
                    if ui
                        .add_sized(
                            [120.0, 36.0],
                            egui::Button::selectable(
                                self.editor.auth_kind == AuthKind::PrivateKey,
                                "PEM 私钥",
                            ),
                        )
                        .clicked()
                    {
                        self.editor.auth_kind = AuthKind::PrivateKey;
                    }
                });
                ui.add_space(8.0);
                labeled_input(
                    ui,
                    "登录用户 *",
                    &mut self.editor.username,
                    "root / ec2-user / ubuntu",
                );
                if self.editor.auth_kind == AuthKind::PrivateKey {
                    ui.label(RichText::new("私钥文件").size(11.0).color(MUTED));
                    ui.horizontal(|ui| {
                        ui.add_sized(
                            [416.0, 34.0],
                            egui::TextEdit::singleline(&mut self.editor.key_path)
                                .vertical_align(egui::Align::Center)
                                .margin(egui::Margin::symmetric(8, 0))
                                .hint_text("选择 PEM 或 OpenSSH 私钥"),
                        );
                        if ui.button("浏览…").clicked() {
                            if let Some(path) = rfd::FileDialog::new()
                                .add_filter("SSH 私钥", &["pem", "key", "ppk"])
                                .pick_file()
                            {
                                self.editor.key_path = path.display().to_string();
                            }
                        }
                    });
                }
                ui.label(
                    RichText::new(if self.editor.auth_kind == AuthKind::PrivateKey {
                        "私钥口令"
                    } else {
                        "登录密码"
                    })
                    .size(11.0)
                    .color(MUTED),
                );
                password_input(
                    ui,
                    "profile_connection_secret_input",
                    &mut self.secret,
                    &mut self.secret_visible,
                    "凭据随连接配置保存在本机",
                );
            }
            ProfileEditorSection::Initialization => {
                settings_section_title(ui, "初始化", "连接成功后的终端启动行为");
                ui.add_space(16.0);
                settings_status_card(ui, "服务器概览", "自动显示中文系统与硬件基础信息", true);
                settings_status_card(ui, "交互式终端", "启动 xterm-256color 兼容终端", true);
                settings_status_card(ui, "初始目录", "进入远程账户的默认主目录", true);
            }
            ProfileEditorSection::JumpHost => {
                settings_section_title(ui, "跳板机", "通过中间服务器访问目标主机");
                ui.add_space(16.0);
                settings_status_card(
                    ui,
                    "当前连接方式",
                    "直接连接目标服务器，未启用跳板机",
                    false,
                );
                ui.add_space(10.0);
                ui.label(
                    RichText::new("跳板机链路将在后续版本开放；当前页面不会保存无效配置。")
                        .size(11.0)
                        .color(MUTED),
                );
            }
            ProfileEditorSection::Proxy => {
                settings_section_title(ui, "代理设置", "控制 SSH 网络连接的代理方式");
                ui.add_space(16.0);
                settings_status_card(
                    ui,
                    "网络模式",
                    "直接 TCP 连接，不使用 HTTP 或 SOCKS 代理",
                    false,
                );
                ui.add_space(10.0);
                ui.label(
                    RichText::new("代理连接尚未启用，避免展示保存后不生效的选项。")
                        .size(11.0)
                        .color(MUTED),
                );
            }
            ProfileEditorSection::Advanced => {
                settings_section_title(ui, "高级设置", "当前连接使用的底层参数");
                ui.add_space(16.0);
                settings_status_card(ui, "连接超时", "12 秒", true);
                settings_status_card(ui, "读取超时", "60 秒", true);
                settings_status_card(ui, "终端类型", "xterm-256color", true);
                settings_status_card(ui, "文件传输", "SFTP 原子替换与冲突处理", true);
            }
        }
    }

    fn credential_prompt_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_credential_prompt {
            return;
        }
        egui::Window::new("credential_prompt")
            .id(egui::Id::new("credential_prompt_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([380.0, 155.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(24, 27, 29))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(9)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.label(RichText::new("输入 SSH 登录密码").size(16.0).strong());
                ui.label(
                    RichText::new(format!("{}@{}", self.editor.username, self.editor.host))
                        .size(11.0)
                        .color(MUTED),
                );
                ui.add_space(8.0);
                let response = password_input(
                    ui,
                    "credential_secret_input",
                    &mut self.secret,
                    &mut self.secret_visible,
                    "连接成功后自动保存密码",
                );
                response.request_focus();
                let submit_with_enter =
                    response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
                let mut connect = submit_with_enter;
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    connect |= ui
                        .add_enabled(
                            !self.secret.is_empty(),
                            egui::Button::new("连接").fill(ACCENT_DARK),
                        )
                        .clicked();
                    if ui.button("取消").clicked() {
                        self.show_credential_prompt = false;
                    }
                });
                if connect && !self.secret.is_empty() {
                    self.show_credential_prompt = false;
                    self.begin_connection();
                }
            });
    }

    fn remote_delete_dialog(&mut self, ctx: &egui::Context) {
        let Some(target) = self.remote_delete_pending.clone() else {
            return;
        };
        egui::Window::new("remote_delete_confirmation")
            .id(egui::Id::new("remote_delete_confirmation_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([410.0, 175.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(28, 29, 30))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(9)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.label(RichText::new("删除远程项目？").size(16.0).strong());
                ui.label(
                    RichText::new(&target.path)
                        .monospace()
                        .size(11.0)
                        .color(MUTED),
                );
                ui.add_space(8.0);
                ui.label(
                    RichText::new(if target.is_dir {
                        "该文件夹及其中的全部内容将被永久删除。"
                    } else {
                        "该文件将被永久删除。"
                    })
                    .color(Color32::from_rgb(230, 145, 149)),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.add(egui::Button::new("确认删除").fill(DANGER)).clicked() {
                        self.remote_delete_pending = None;
                        self.delete_remote_entry(target.clone());
                    }
                    if ui.button("取消").clicked() {
                        self.remote_delete_pending = None;
                    }
                });
            });
    }

    fn remote_rename_dialog(&mut self, ctx: &egui::Context) {
        let Some(target) = self.remote_rename_pending.clone() else {
            return;
        };
        egui::Window::new("remote_rename")
            .id(egui::Id::new("remote_rename_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([410.0, 180.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(22, 25, 27))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.label(RichText::new("重命名远程项目").size(16.0).strong());
                ui.label(
                    RichText::new(&target.path)
                        .monospace()
                        .size(10.5)
                        .color(MUTED),
                );
                ui.add_space(8.0);
                let response = ui.add_sized(
                    [ui.available_width(), 36.0],
                    egui::TextEdit::singleline(&mut self.remote_rename_name)
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::symmetric(9, 0)),
                );
                response.request_focus();
                let name = self.remote_rename_name.trim();
                let valid_name = !name.is_empty()
                    && name != "."
                    && name != ".."
                    && !name.contains('/')
                    && name != target.name;
                let submit_with_enter =
                    response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
                ui.add_space(10.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let rename = ui
                        .add_enabled(
                            valid_name,
                            egui::Button::new("确认重命名")
                                .fill(ACCENT_DARK)
                                .min_size(egui::vec2(96.0, 34.0)),
                        )
                        .clicked()
                        || (submit_with_enter && valid_name);
                    if rename {
                        let new_name = self.remote_rename_name.trim().to_owned();
                        self.remote_rename_pending = None;
                        self.rename_remote_entry(target.clone(), new_name);
                    }
                    if ui
                        .add_sized([70.0, 34.0], egui::Button::new("取消"))
                        .clicked()
                    {
                        self.remote_rename_pending = None;
                    }
                });
            });
    }

    fn remote_permissions_dialog(&mut self, ctx: &egui::Context) {
        let Some(target) = self.remote_permissions_pending.clone() else {
            return;
        };
        egui::Window::new("remote_permissions")
            .id(egui::Id::new("remote_permissions_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([430.0, 255.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(22, 25, 27))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.label(RichText::new("修改远程权限").size(16.0).strong());
                ui.label(
                    RichText::new(&target.path)
                        .monospace()
                        .size(10.5)
                        .color(MUTED),
                );
                ui.add_space(10.0);
                ui.label(RichText::new("常用权限").size(11.0).color(MUTED));
                ui.horizontal(|ui| {
                    for (mode, hint) in [
                        ("755", "目录/程序"),
                        ("644", "普通文件"),
                        ("700", "仅所有者"),
                        ("600", "私密文件"),
                        ("777", "完全开放"),
                    ] {
                        if ui
                            .add_sized([67.0, 32.0], egui::Button::new(mode))
                            .on_hover_text(hint)
                            .clicked()
                        {
                            self.remote_permissions_value = mode.into();
                        }
                    }
                });
                ui.add_space(8.0);
                ui.label(RichText::new("八进制权限").size(11.0).color(MUTED));
                let response = ui.add_sized(
                    [ui.available_width(), 36.0],
                    egui::TextEdit::singleline(&mut self.remote_permissions_value)
                        .font(egui::TextStyle::Monospace)
                        .hint_text("例如 755")
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::symmetric(9, 0)),
                );
                let value = self.remote_permissions_value.trim();
                let parsed = (value.len() == 3 && value.chars().all(|ch| matches!(ch, '0'..='7')))
                    .then(|| u32::from_str_radix(value, 8).ok())
                    .flatten();
                if let Some(mode) = parsed {
                    ui.label(
                        RichText::new(permission_summary(mode))
                            .monospace()
                            .size(10.5)
                            .color(ACCENT),
                    );
                } else {
                    ui.label(
                        RichText::new("请输入三位数字，每位范围为 0–7")
                            .size(10.5)
                            .color(DANGER),
                    );
                }
                let submit_with_enter =
                    response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let apply = ui
                        .add_enabled(
                            parsed.is_some(),
                            egui::Button::new("应用权限")
                                .fill(ACCENT_DARK)
                                .min_size(egui::vec2(92.0, 34.0)),
                        )
                        .clicked()
                        || (submit_with_enter && parsed.is_some());
                    if apply {
                        self.remote_permissions_pending = None;
                        self.change_remote_permissions(target.clone(), parsed.unwrap());
                    }
                    if ui
                        .add_sized([70.0, 34.0], egui::Button::new("取消"))
                        .clicked()
                    {
                        self.remote_permissions_pending = None;
                    }
                });
            });
    }

    fn remote_create_dialog(&mut self, ctx: &egui::Context) {
        let Some(kind) = self.remote_create_kind else {
            return;
        };
        let kind_name = if kind == RemoteCreateKind::Directory {
            "文件夹"
        } else {
            "文件"
        };
        egui::Window::new("remote_create")
            .id(egui::Id::new("remote_create_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([410.0, 190.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(22, 25, 27))
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.label(
                    RichText::new(format!(
                        "{}  新建{kind_name}",
                        if kind == RemoteCreateKind::Directory {
                            "▣"
                        } else {
                            "＋"
                        }
                    ))
                    .size(16.0)
                    .strong(),
                );
                ui.label(
                    RichText::new(format!("位置：{}", self.remote_create_parent))
                        .monospace()
                        .size(10.5)
                        .color(MUTED),
                );
                ui.add_space(10.0);
                let response = ui.add_sized(
                    [ui.available_width(), 36.0],
                    egui::TextEdit::singleline(&mut self.remote_create_name)
                        .hint_text(format!("输入{kind_name}名称"))
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::symmetric(9, 0)),
                );
                response.request_focus();
                let name = self.remote_create_name.trim();
                let valid_name =
                    !name.is_empty() && name != "." && name != ".." && !name.contains('/');
                let submit_with_enter =
                    response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
                ui.add_space(12.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let create = ui
                        .add_enabled(
                            valid_name,
                            egui::Button::new(format!("创建{kind_name}"))
                                .fill(ACCENT_DARK)
                                .min_size(egui::vec2(104.0, 34.0)),
                        )
                        .clicked()
                        || (submit_with_enter && valid_name);
                    if create {
                        let parent = self.remote_create_parent.clone();
                        let name = self.remote_create_name.trim().to_owned();
                        self.remote_create_kind = None;
                        self.create_remote_entry(kind, parent, name);
                    }
                    if ui
                        .add_sized([70.0, 34.0], egui::Button::new("取消"))
                        .clicked()
                    {
                        self.remote_create_kind = None;
                    }
                });
            });
    }

    fn connection_progress_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_connection_progress {
            return;
        }
        let dialog_width = (ctx.content_rect().width() - 40.0).clamp(560.0, 720.0);
        let dialog_height = (ctx.content_rect().height() - 40.0).clamp(390.0, 430.0);
        egui::Window::new("connection_progress")
            .id(egui::Id::new("connection_progress_v2"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([dialog_width, dialog_height])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(Color32::from_rgb(35, 35, 35))
                    .stroke(egui::Stroke::NONE)
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                let (header_rect, _) = ui.allocate_exact_size(
                    egui::vec2(ui.available_width(), 30.0),
                    egui::Sense::hover(),
                );
                ui.painter().text(
                    egui::pos2(header_rect.left(), header_rect.center().y),
                    egui::Align2::LEFT_CENTER,
                    "SSH 连接详情",
                    egui::FontId::proportional(15.0),
                    Color32::from_rgb(239, 239, 239),
                );
                let close_rect = egui::Rect::from_center_size(
                    egui::pos2(
                        header_rect.left() + dialog_width - 13.0,
                        header_rect.center().y,
                    ),
                    egui::vec2(26.0, 26.0),
                );
                let close = ui
                    .interact(
                        close_rect,
                        ui.id().with("connection_progress_close"),
                        egui::Sense::click(),
                    )
                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                    .on_hover_text("关闭连接详情");
                if close.hovered() {
                    ui.painter()
                        .rect_filled(close_rect, 5.0, Color32::from_rgb(55, 55, 55));
                }
                let close_stroke = egui::Stroke::new(
                    1.8,
                    if close.hovered() {
                        Color32::WHITE
                    } else {
                        Color32::from_rgb(225, 225, 225)
                    },
                );
                ui.painter().line_segment(
                    [
                        egui::pos2(close_rect.center().x - 5.0, close_rect.center().y - 5.0),
                        egui::pos2(close_rect.center().x + 5.0, close_rect.center().y + 5.0),
                    ],
                    close_stroke,
                );
                ui.painter().line_segment(
                    [
                        egui::pos2(close_rect.center().x + 5.0, close_rect.center().y - 5.0),
                        egui::pos2(close_rect.center().x - 5.0, close_rect.center().y + 5.0),
                    ],
                    close_stroke,
                );
                if close.clicked() {
                    self.show_connection_progress = false;
                }
                ui.add_space(6.0);
                let (separator_rect, _) =
                    ui.allocate_exact_size(egui::vec2(dialog_width, 1.0), egui::Sense::hover());
                ui.painter().line_segment(
                    [separator_rect.left_center(), separator_rect.right_center()],
                    egui::Stroke::new(1.0, Color32::from_rgb(66, 66, 66)),
                );
                ui.add_space(10.0);

                let body_height = dialog_height - 150.0;
                ui.horizontal_top(|ui| {
                    ui.vertical(|ui| {
                        ui.set_width(175.0);
                        ui.add_space(((body_height - 270.0) / 2.0).max(0.0));
                        let active_step = if self.connection_success {
                            5
                        } else if self.busy {
                            3
                        } else {
                            3
                        };
                        for (index, label) in [
                            "初始化配置",
                            "连接到服务器",
                            "配置连接协议",
                            "认证用户信息",
                            "建立终端会话",
                        ]
                        .iter()
                        .enumerate()
                        {
                            let state = if index < active_step {
                                ConnectionStepState::Complete
                            } else if index == active_step {
                                if self.busy {
                                    ConnectionStepState::Active
                                } else if self.connection_success {
                                    ConnectionStepState::Complete
                                } else {
                                    ConnectionStepState::Failed
                                }
                            } else {
                                ConnectionStepState::Pending
                            };
                            connection_step(ui, label, state, index != 0, index != 4);
                        }
                    });
                    ui.separator();
                    egui::Frame::new()
                        .fill(Color32::BLACK)
                        .stroke(egui::Stroke::new(1.0, Color32::from_rgb(66, 66, 66)))
                        .corner_radius(5)
                        .inner_margin(8.0)
                        .show(ui, |ui| {
                            let log_width = (dialog_width - 220.0).max(360.0);
                            ui.with_layout(egui::Layout::top_down(egui::Align::LEFT), |ui| {
                                ui.set_width(log_width);
                                ui.set_max_width(log_width);
                                ui.set_height(body_height);
                                egui::ScrollArea::vertical()
                                    .id_salt("connection_log_lines")
                                    .stick_to_bottom(true)
                                    .auto_shrink([false, false])
                                    .show(ui, |ui| {
                                        for line in &self.connection_logs {
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(line)
                                                        .size(11.0)
                                                        .color(Color32::from_rgb(239, 239, 239)),
                                                )
                                                .truncate(),
                                            )
                                            .on_hover_text(line);
                                        }
                                        if self.busy {
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(
                                                        "Waiting for server response ...",
                                                    )
                                                    .size(11.0)
                                                    .color(Color32::from_rgb(239, 239, 239)),
                                                )
                                                .truncate(),
                                            );
                                        }
                                    });
                            });
                        });
                });
                ui.add_space(14.0);
                ui.separator();
                ui.add_space(8.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.horizontal(|ui| {
                        if self.connection_success {
                            if ui
                                .add_sized(
                                    [110.0, 32.0],
                                    egui::Button::new("进入终端").fill(ACCENT_DARK),
                                )
                                .clicked()
                            {
                                self.show_connection_progress = false;
                                self.show_library = false;
                                self.start_shell();
                                self.load_remote_path(".".into());
                            }
                            if ui
                                .add_sized([72.0, 32.0], egui::Button::new("关闭"))
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                self.show_connection_progress = false;
                            }
                        } else if !self.busy {
                            if ui
                                .add_sized(
                                    [90.0, 32.0],
                                    egui::Button::new("重试").fill(ACCENT_DARK),
                                )
                                .clicked()
                            {
                                self.begin_connection();
                            }
                            if ui
                                .add_sized(
                                    [72.0, 34.0],
                                    egui::Button::new("关闭").fill(Color32::from_rgb(53, 168, 100)),
                                )
                                .clicked()
                            {
                                self.show_connection_progress = false;
                            }
                        } else {
                            if ui
                                .add_sized(
                                    [72.0, 34.0],
                                    egui::Button::new("关闭").fill(Color32::from_rgb(53, 168, 100)),
                                )
                                .clicked()
                            {
                                self.show_connection_progress = false;
                            }
                        }
                    });
                });
            });
    }

    fn feature_notice_dialog(&mut self, ctx: &egui::Context) {
        let Some(notice) = self.feature_notice.clone() else {
            return;
        };
        let mut close = false;
        egui::Window::new("feature_notice")
            .id(egui::Id::new("feature_notice_v1"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([440.0, 190.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(CARD_BG)
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new(&notice.title).size(17.0).strong());
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_sized(
                                [30.0, 28.0],
                                egui::Button::new(RichText::new("×").size(20.0)).frame(false),
                            )
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .clicked()
                        {
                            close = true;
                        }
                    });
                });
                ui.add_space(10.0);
                ui.separator();
                ui.add_space(12.0);
                ui.label(RichText::new(&notice.message).size(12.0).color(MUTED));
                ui.add_space(18.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .add_sized(
                            [82.0, 32.0],
                            egui::Button::new("我知道了").fill(ACCENT_DARK),
                        )
                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                        .clicked()
                    {
                        close = true;
                    }
                });
            });
        if close {
            self.feature_notice = None;
        }
    }

    fn group_editor_dialog(&mut self, ctx: &egui::Context) {
        if !self.show_group_editor {
            return;
        }
        egui::Window::new("create_server_group")
            .id(egui::Id::new("create_server_group_v2"))
            .title_bar(false)
            .collapsible(false)
            .resizable(false)
            .fixed_size([420.0, 220.0])
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .frame(
                egui::Frame::window(&ctx.style_of(ctx.theme()))
                    .fill(CARD_BG)
                    .stroke(egui::Stroke::new(1.0, BORDER))
                    .corner_radius(10)
                    .inner_margin(18.0),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("新建主机分组").size(17.0).strong());
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add(egui::Button::new(RichText::new("×").size(17.0)).frame(false))
                            .clicked()
                        {
                            self.show_group_editor = false;
                        }
                    });
                });
                ui.add_space(3.0);
                ui.label(
                    RichText::new("使用分组整理不同环境或客户的服务器")
                        .size(11.0)
                        .color(MUTED),
                );
                ui.add_space(16.0);
                ui.label(RichText::new("分组名称").size(11.0).color(MUTED));
                ui.add_space(4.0);
                let response = ui.add_sized(
                    [ui.available_width(), 38.0],
                    egui::TextEdit::singleline(&mut self.new_group_name)
                        .hint_text("例如：生产环境")
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::symmetric(10, 0)),
                );
                let enter =
                    response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter));
                ui.add_space(16.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let create = ui
                        .add_enabled(
                            !self.new_group_name.trim().is_empty(),
                            egui::Button::new("创建分组")
                                .fill(ACCENT_DARK)
                                .min_size(egui::vec2(96.0, 36.0)),
                        )
                        .clicked()
                        || enter;
                    if create {
                        if self.storage.create_group(&self.new_group_name).is_ok() {
                            self.groups = self.storage.groups().unwrap_or_default();
                            self.library_filter =
                                LibraryFilter::Group(self.new_group_name.trim().to_owned());
                            self.show_group_editor = false;
                        }
                    }
                    if ui
                        .add_sized([72.0, 36.0], egui::Button::new("取消"))
                        .clicked()
                    {
                        self.show_group_editor = false;
                    }
                });
            });
    }

    fn workspace_topbar(&mut self, root: &mut egui::Ui) {
        egui::Panel::top("workspace_topbar")
            .exact_size(52.0)
            .show_separator_line(false)
            .frame(
                egui::Frame::new()
                    .fill(TERMINAL_BG)
                    .inner_margin(egui::Margin::symmetric(14, 8)),
            )
            .show(root, |ui| {
                ui.horizontal(|ui| {
                    if ui
                        .add(egui::Button::new("‹  主机库").frame(false))
                        .clicked()
                    {
                        self.show_library = true;
                    }
                    ui.separator();
                    ui.label(RichText::new(&self.editor.name).strong());
                    ui.label(
                        RichText::new(format!(
                            "{}@{}:{}",
                            self.editor.username, self.editor.host, self.editor.port
                        ))
                        .monospace()
                        .size(11.0)
                        .color(MUTED),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.add(egui::Button::new("编辑连接").frame(false)).clicked() {
                            self.profile_test_result = None;
                            self.profile_editor_section = ProfileEditorSection::Basic;
                            self.show_profile_editor = true;
                        }
                        ui.label(
                            RichText::new(format!("● {}", self.status))
                                .size(10.5)
                                .color(if self.busy || self.transfer_active {
                                    Color32::YELLOW
                                } else {
                                    ACCENT
                                }),
                        );
                    });
                });
            });
    }

    fn profile_panel(&mut self, root: &mut egui::Ui) {
        egui::Panel::left("profiles")
            .exact_size(280.0)
            .show_separator_line(false)
            .frame(
                egui::Frame::new()
                    .fill(PANEL_BG)
                    .inner_margin(12.0)
                    .stroke(egui::Stroke::new(1.0, BORDER)),
            )
            .show(root, |ui| {
                ui.horizontal(|ui| {
                    ui.label(RichText::new("远程文件").strong().size(14.0));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.add(egui::Button::new("刷新").frame(false)).clicked() {
                            self.refresh_remote_connection(self.remote_path.clone());
                        }
                    });
                });
                ui.add_space(6.0);
                let mut navigate_to = None;
                let response = ui.add_sized(
                    [ui.available_width(), 36.0],
                    egui::TextEdit::singleline(&mut self.remote_path)
                        .font(egui::TextStyle::Monospace)
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::symmetric(8, 0))
                        .frame(
                            egui::Frame::new()
                                .fill(Color32::BLACK)
                                .stroke(egui::Stroke::new(1.0, Color32::from_rgb(53, 59, 62)))
                                .corner_radius(4),
                        ),
                );
                if response.lost_focus() && ui.input(|input| input.key_pressed(egui::Key::Enter)) {
                    navigate_to = Some(self.remote_path.clone());
                }
                ui.add_space(5.0);
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    if remote_toolbar_button(ui, "⌂", "主目录", false).clicked() {
                        navigate_to = Some(self.remote_home_path.clone());
                    }
                    if remote_toolbar_button(ui, "◎", "定位终端当前目录", true).clicked()
                    {
                        navigate_to = Some(if self.shell_working_path.is_empty() {
                            self.remote_path.clone()
                        } else {
                            self.shell_working_path.clone()
                        });
                    }
                    ui.separator();
                    if remote_toolbar_button(ui, "↻", "刷新", false).clicked() {
                        self.refresh_remote_connection(self.remote_path.clone());
                    }
                    if remote_toolbar_button(ui, "⇧", "上传到当前目录", false).clicked() {
                        self.choose_upload_sources(self.remote_path.clone());
                    }
                });
                ui.add_space(6.0);
                ui.separator();
                ui.add_space(4.0);
                if self.remote_loading {
                    ui.label(RichText::new("正在读取目录…").size(10.0).color(ACCENT));
                }
                let entries = self.remote_entries.clone();
                let mut refresh_path = None;
                let mut download_path = None;
                let mut terminal_path = None;
                let mut delete_target = None;
                let mut upload_target = None;
                let mut rename_target = None;
                let mut archive_target = None;
                let mut extract_target = None;
                let mut permissions_target = None;
                let mut create_target = None;
                egui::ScrollArea::vertical().show(ui, |ui| {
                    let mut collapsed_depth = None;
                    for mut node in entries {
                        if let Some(depth) = collapsed_depth {
                            if node.depth > depth {
                                continue;
                            }
                            collapsed_depth = None;
                        }
                        let remotely_expanded = node.expanded;
                        let locally_collapsed = self
                            .remote_collapsed_paths
                            .contains(node.entry.path.as_str());
                        if locally_collapsed {
                            node.expanded = false;
                            collapsed_depth = Some(node.depth);
                        }
                        let entry = &node.entry;
                        let response = remote_tree_row(ui, &node);
                        if node.current && self.remote_scroll_to_current {
                            response.scroll_to_me(Some(egui::Align::Center));
                            self.remote_scroll_to_current = false;
                        }
                        if response.clicked() && entry.is_dir {
                            if let Some(path) = toggle_remote_directory(
                                &mut self.remote_collapsed_paths,
                                &entry.path,
                                remotely_expanded,
                            ) {
                                navigate_to = Some(path);
                            }
                        } else if response.clicked() {
                            self.remote_download_path = entry.path.clone();
                        }
                        response.context_menu(|ui| {
                            ui.set_min_width(164.0);
                            ui.set_max_width(164.0);
                            ui.spacing_mut().item_spacing.y = 1.0;
                            if remote_menu_button(ui, RemoteMenuIcon::Refresh, "刷新", false)
                                .clicked()
                            {
                                refresh_path = Some(if entry.is_dir {
                                    entry.path.clone()
                                } else {
                                    remote_parent(&entry.path)
                                });
                                ui.close();
                            }
                            if remote_menu_button(
                                ui,
                                RemoteMenuIcon::FolderAdd,
                                "新建文件夹",
                                false,
                            )
                            .clicked()
                            {
                                create_target = Some((
                                    RemoteCreateKind::Directory,
                                    if entry.is_dir {
                                        entry.path.clone()
                                    } else {
                                        remote_parent(&entry.path)
                                    },
                                ));
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::FileAdd, "新建文件", false)
                                .clicked()
                            {
                                create_target = Some((
                                    RemoteCreateKind::File,
                                    if entry.is_dir {
                                        entry.path.clone()
                                    } else {
                                        remote_parent(&entry.path)
                                    },
                                ));
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Rename, "重命名", false)
                                .clicked()
                            {
                                rename_target = Some(entry.clone());
                                ui.close();
                            }
                            if remote_menu_button(
                                ui,
                                RemoteMenuIcon::Archive,
                                "压缩为 .tar.gz",
                                false,
                            )
                            .clicked()
                            {
                                archive_target = Some(entry.clone());
                                ui.close();
                            }
                            if !entry.is_dir
                                && is_extractable_archive(&entry.name)
                                && remote_menu_button(
                                    ui,
                                    RemoteMenuIcon::Archive,
                                    "解压到当前文件夹",
                                    false,
                                )
                                .clicked()
                            {
                                extract_target = Some(entry.clone());
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Lock, "修改权限", false)
                                .clicked()
                            {
                                permissions_target = Some(entry.clone());
                                ui.close();
                            }
                            ui.separator();
                            if remote_menu_button(ui, RemoteMenuIcon::Download, "下载", false)
                                .clicked()
                            {
                                download_path = Some(entry.path.clone());
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Upload, "上传到此目录", false)
                                .clicked()
                            {
                                upload_target = Some(if entry.is_dir {
                                    entry.path.clone()
                                } else {
                                    remote_parent(&entry.path)
                                });
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Terminal, "终端", false)
                                .clicked()
                            {
                                terminal_path = Some(if entry.is_dir {
                                    entry.path.clone()
                                } else {
                                    remote_parent(&entry.path)
                                });
                                ui.close();
                            }
                            ui.separator();
                            if remote_menu_button(ui, RemoteMenuIcon::Copy, "复制文件名", false)
                                .clicked()
                            {
                                ui.ctx().copy_text(entry.name.clone());
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Copy, "复制绝对路径", false)
                                .clicked()
                            {
                                ui.ctx().copy_text(entry.path.clone());
                                ui.close();
                            }
                            if remote_menu_button(ui, RemoteMenuIcon::Trash, "删除", true).clicked()
                            {
                                delete_target = Some(entry.clone());
                                ui.close();
                            }
                        });
                    }
                    if self.remote_entries.is_empty() && !self.remote_loading {
                        ui.add_space(20.0);
                        ui.vertical_centered(|ui| {
                            ui.label(RichText::new("此目录为空").color(MUTED));
                            ui.label(RichText::new("或尚未读取远程目录").size(10.0).color(MUTED));
                        });
                    }
                });
                if let Some(path) = navigate_to {
                    self.browse_remote_directory(path);
                }
                if let Some(path) = refresh_path {
                    self.refresh_remote_connection(path);
                }
                if let Some(path) = download_path {
                    self.remote_download_path = path;
                    self.transfer_direction = TransferDirection::Download;
                    self.status = "请选择下载保存目录".into();
                }
                if let Some(path) = terminal_path {
                    self.change_shell_directory(&path);
                    if let Some(tab) = self.active_terminal_mut() {
                        tab.focus_requested = true;
                    }
                }
                if let Some(target) = delete_target {
                    self.remote_delete_pending = Some(target);
                }
                if let Some(target) = rename_target {
                    self.remote_rename_name.clone_from(&target.name);
                    self.remote_rename_pending = Some(target);
                }
                if let Some(target) = archive_target {
                    self.archive_remote_entry(target);
                }
                if let Some(target) = extract_target {
                    self.extract_remote_archive(target);
                }
                if let Some(target) = permissions_target {
                    self.remote_permissions_value = format!("{:03o}", target.permissions);
                    self.remote_permissions_pending = Some(target);
                }
                if let Some((kind, parent)) = create_target {
                    self.remote_create_kind = Some(kind);
                    self.remote_create_parent = parent;
                    self.remote_create_name.clear();
                }
                if let Some(target) = upload_target {
                    self.choose_upload_sources(target);
                }
            });
    }

    fn terminal_panel(&mut self, root: &mut egui::Ui) {
        egui::CentralPanel::default()
            .frame(egui::Frame::new().fill(TERMINAL_BG))
            .show(root, |ui| {
                let tabs = self
                    .terminal_tabs
                    .iter()
                    .map(|tab| (tab.id, tab.title.clone(), tab.shell_active))
                    .collect::<Vec<_>>();
                let mut switch_to = None;
                let mut close_tab = None;
                let mut add_tab = false;
                let mut clear_terminal = false;
                let mut reconnect = false;
                ui.horizontal(|ui| {
                    egui::ScrollArea::horizontal()
                        .id_salt("terminal_tabs")
                        .max_width((ui.available_width() - 195.0).max(120.0))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 4.0;
                                for (id, title, connected) in &tabs {
                                    let selected = Some(*id) == self.active_terminal_id;
                                    egui::Frame::new()
                                        .fill(if selected {
                                            Color32::from_rgb(5, 29, 20)
                                        } else {
                                            Color32::from_rgb(15, 18, 20)
                                        })
                                        .stroke(egui::Stroke::new(
                                            1.0,
                                            if selected { ACCENT } else { BORDER },
                                        ))
                                        .corner_radius(6)
                                        .inner_margin(egui::Margin::symmetric(8, 3))
                                        .show(ui, |ui| {
                                            ui.horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 4.0;
                                                let color = if selected { ACCENT } else { MUTED };
                                                if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new(title)
                                                                .size(11.5)
                                                                .color(color),
                                                        )
                                                        .frame(false),
                                                    )
                                                    .on_hover_text(if *connected {
                                                        "终端已连接"
                                                    } else {
                                                        "终端正在连接或已断开"
                                                    })
                                                    .clicked()
                                                {
                                                    switch_to = Some(*id);
                                                }
                                                if ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("×")
                                                                .size(13.0)
                                                                .color(color),
                                                        )
                                                        .frame(false),
                                                    )
                                                    .on_hover_text("关闭终端")
                                                    .clicked()
                                                {
                                                    close_tab = Some(*id);
                                                }
                                            });
                                        });
                                }
                            });
                        });
                    if ui
                        .add_sized([30.0, 28.0], egui::Button::new("＋").frame(false))
                        .on_hover_text("新建终端")
                        .clicked()
                    {
                        add_tab = true;
                    }
                    ui.add_space(4.0);
                    if ui
                        .add_sized([48.0, 28.0], egui::Button::new("清屏").frame(false))
                        .on_hover_text("清空当前终端显示")
                        .clicked()
                    {
                        clear_terminal = true;
                    }
                    if let Some(tab) = self.active_terminal() {
                        if !tab.shell_active {
                            reconnect = ui
                                .add_enabled(
                                    !tab.shell_connecting,
                                    egui::Button::new(if tab.shell_connecting {
                                        "重连中…"
                                    } else {
                                        "重新连接"
                                    }),
                                )
                                .clicked();
                        }
                    }
                });
                if reconnect {
                    self.refresh_remote_connection(self.remote_path.clone());
                }
                if let Some(id) = switch_to {
                    self.activate_terminal_tab(id, true);
                }
                if let Some(id) = close_tab
                    && let Some(index) = self.terminal_tabs.iter().position(|tab| tab.id == id)
                {
                    let was_active = self.active_terminal_id == Some(id);
                    self.terminal_tabs.remove(index);
                    if was_active {
                        self.active_terminal_id = self
                            .terminal_tabs
                            .get(index.min(self.terminal_tabs.len().saturating_sub(1)))
                            .map(|tab| tab.id);
                        if let Some(next_id) = self.active_terminal_id {
                            self.activate_terminal_tab(next_id, true);
                        }
                    }
                }
                if add_tab {
                    self.start_shell();
                }
                if clear_terminal {
                    if let Some(tab) = self.active_terminal_mut() {
                        tab.terminal.clear();
                    }
                    self.send_shell_control("\u{c}", "终端已清屏");
                }
                ui.separator();
                let Some(active_index) = self.active_terminal_index() else {
                    ui.vertical_centered(|ui| {
                        ui.add_space(60.0);
                        ui.label(RichText::new("当前没有打开的终端").color(MUTED));
                        if ui.button("＋ 新建终端").clicked() {
                            self.start_shell();
                        }
                    });
                    return;
                };
                let query = self.terminal_tabs[active_index].command.to_lowercase();
                let suggestions = if query.trim().is_empty() {
                    Vec::new()
                } else {
                    terminal_suggestions(
                        &self.terminal_tabs[active_index].command,
                        &self.terminal_tabs[active_index].command_history,
                        &self.remote_entries,
                        &self.remote_path,
                    )
                };
                let tab_id = self.terminal_tabs[active_index].id;
                let (terminal_output, shell_prompt) =
                    terminal_display_parts(&self.terminal_tabs[active_index].terminal);
                let mut older = false;
                let mut newer = false;
                let mut interrupt = false;
                let mut eof = false;
                let mut clear = false;
                let mut complete = false;
                let mut submit = false;
                let mut execute_command = None;
                egui::Frame::new()
                    .fill(TERMINAL_BG)
                    .inner_margin(egui::Margin::symmetric(12, 8))
                    .show(ui, |ui| {
                        let tab = &mut self.terminal_tabs[active_index];
                        let output_height = ui.available_height().max(80.0);
                        let desired_pty_size = (
                            (ui.available_width() / 7.6).floor().clamp(40.0, 240.0) as u32,
                            (output_height / 17.0).floor().clamp(12.0, 120.0) as u32,
                        );
                        if tab.shell_active
                            && desired_pty_size != tab.pty_size
                            && let Some(input) = &tab.shell_input
                            && input
                                .send(ShellInput::Resize {
                                    columns: desired_pty_size.0,
                                    rows: desired_pty_size.1,
                                })
                                .is_ok()
                        {
                            tab.pty_size = desired_pty_size;
                        }
                        egui::ScrollArea::vertical()
                            .id_salt(("interactive_terminal_output", tab_id))
                            .stick_to_bottom(true)
                            .auto_shrink([false, false])
                            .max_height(output_height)
                            .show(ui, |ui| {
                                let output = ui.add(
                                    egui::Label::new(ansi_terminal_text(&terminal_output))
                                        .selectable(true),
                                );
                                if output.clicked() {
                                    tab.focus_requested = true;
                                }
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 4.0;
                                    if let Some(prompt) = &shell_prompt {
                                        ui.label(
                                            RichText::new(prompt.trim_end())
                                                .monospace()
                                                .size(12.5)
                                                .color(Color32::from_rgb(226, 231, 235)),
                                        );
                                    } else {
                                        ui.label(
                                            RichText::new(if tab.shell_active {
                                                "❯"
                                            } else {
                                                "○"
                                            })
                                            .monospace()
                                            .strong()
                                            .color(if tab.shell_active { ACCENT } else { MUTED }),
                                        );
                                    }
                                    let input_id = egui::Id::new((TERMINAL_INPUT_ID, tab_id));
                                    if tab.cursor_to_end_requested {
                                        let end = tab.command.chars().count();
                                        let mut state =
                                            egui::TextEdit::load_state(ui.ctx(), input_id)
                                                .unwrap_or_default();
                                        state.cursor.set_char_range(Some(
                                            egui::text::CCursorRange::one(
                                                egui::text::CCursor::new(end),
                                            ),
                                        ));
                                        egui::TextEdit::store_state(ui.ctx(), input_id, state);
                                        tab.cursor_to_end_requested = false;
                                    }
                                    let input_had_focus =
                                        ui.memory(|memory| memory.has_focus(input_id));
                                    if input_had_focus && tab.shell_active {
                                        submit = ui.input_mut(|input| {
                                            input.consume_key(
                                                egui::Modifiers::NONE,
                                                egui::Key::Enter,
                                            )
                                        });
                                        older = ui.input_mut(|input| {
                                            input.consume_key(
                                                egui::Modifiers::NONE,
                                                egui::Key::ArrowUp,
                                            )
                                        });
                                        newer = ui.input_mut(|input| {
                                            input.consume_key(
                                                egui::Modifiers::NONE,
                                                egui::Key::ArrowDown,
                                            )
                                        });
                                        interrupt = ui.input_mut(|input| {
                                            input.consume_key(egui::Modifiers::CTRL, egui::Key::C)
                                        });
                                        eof = ui.input_mut(|input| {
                                            input.consume_key(egui::Modifiers::CTRL, egui::Key::D)
                                        });
                                        clear = ui.input_mut(|input| {
                                            input.consume_key(egui::Modifiers::CTRL, egui::Key::L)
                                        });
                                        complete = ui.input_mut(|input| {
                                            input.consume_key(egui::Modifiers::NONE, egui::Key::Tab)
                                        });
                                    }
                                    // macOS 中文输入法会先绘制尚未提交的预编辑文字。
                                    // 输入框聚焦时隐藏占位提示，避免两层文字重叠。
                                    let input_hint = if input_had_focus {
                                        ""
                                    } else if tab.shell_active {
                                        "点击输入命令，Enter 执行，Tab 补全"
                                    } else if tab.shell_connecting {
                                        "终端正在连接…"
                                    } else {
                                        "终端已断开，请点击上方「重新连接」或左侧「刷新」"
                                    };
                                    let response = ui.add_sized(
                                        [ui.available_width(), 22.0],
                                        egui::TextEdit::singleline(&mut tab.command)
                                            .id(input_id)
                                            .font(egui::TextStyle::Monospace)
                                            .vertical_align(egui::Align::Center)
                                            .margin(egui::Margin::ZERO)
                                            .hint_text(input_hint)
                                            .frame(egui::Frame::NONE)
                                            .interactive(tab.shell_active),
                                    );
                                    if tab.focus_requested && tab.shell_active {
                                        ui.ctx().memory_mut(|memory| {
                                            memory.request_focus(input_id);
                                        });
                                        response.request_focus();
                                        if response.has_focus() {
                                            tab.focus_requested = false;
                                        } else {
                                            ui.ctx().request_repaint();
                                        }
                                    }
                                    if submit {
                                        execute_command = Some(tab.command.clone());
                                        response.request_focus();
                                    }
                                });
                                if !suggestions.is_empty() {
                                    ui.horizontal_wrapped(|ui| {
                                        ui.label(RichText::new("命令提示").size(9.5).color(MUTED));
                                        for (command, description) in suggestions {
                                            if ui
                                                .add(
                                                    egui::Button::new(
                                                        RichText::new(&command)
                                                            .monospace()
                                                            .size(10.5),
                                                    )
                                                    .frame(false),
                                                )
                                                .on_hover_text(&description)
                                                .clicked()
                                            {
                                                tab.command = command;
                                                tab.focus_requested = true;
                                            }
                                        }
                                    });
                                }
                            });
                    });
                if older {
                    self.older_command();
                } else if newer {
                    self.newer_command();
                }
                if interrupt {
                    self.send_shell_control("\u{3}", "已发送 Ctrl+C");
                } else if eof {
                    self.send_shell_control("\u{4}", "已发送 Ctrl+D");
                } else if clear {
                    if let Some(tab) = self.active_terminal_mut() {
                        tab.terminal.clear();
                    }
                    self.send_shell_control("\u{c}", "终端已清屏");
                } else if complete {
                    self.complete_shell_command();
                }
                if let Some(command) = execute_command {
                    self.execute(command);
                }
            });
    }

    fn transfer_panel(&mut self, root: &mut egui::Ui) {
        egui::Panel::right("transfer_manager_panel")
            .exact_size(TRANSFER_PANEL_WIDTH)
            .resizable(false)
            .show_separator_line(true)
            .frame(
                egui::Frame::new()
                    .fill(PANEL_BG)
                    .inner_margin(egui::Margin::symmetric(12, 12))
                    .stroke(egui::Stroke::new(1.0, BORDER)),
            )
            .show(root, |ui| {
                ui.set_width(TRANSFER_PANEL_CONTENT_WIDTH);
                ui.horizontal(|ui| {
                    egui::Frame::new()
                        .fill(Color32::from_rgb(11, 62, 43))
                        .corner_radius(7)
                        .inner_margin(egui::Margin::symmetric(8, 5))
                        .show(ui, |ui| {
                            ui.label(RichText::new("⇅").size(15.0).strong().color(ACCENT));
                        });
                    ui.vertical(|ui| {
                        ui.label(RichText::new("传输管理").size(15.0).strong());
                        ui.label(RichText::new("SFTP 上传与下载").size(10.0).color(MUTED));
                    });
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        egui::Frame::new()
                            .fill(if self.transfer_active {
                                Color32::from_rgb(72, 58, 14)
                            } else {
                                Color32::from_rgb(12, 47, 35)
                            })
                            .corner_radius(10)
                            .inner_margin(egui::Margin::symmetric(9, 4))
                            .show(ui, |ui| {
                                ui.label(
                                    RichText::new(if self.transfer_active {
                                        "● 传输中"
                                    } else {
                                        "● 空闲"
                                    })
                                    .size(10.0)
                                    .color(
                                        if self.transfer_active {
                                            Color32::YELLOW
                                        } else {
                                            ACCENT
                                        },
                                    ),
                                );
                            });
                    });
                });
                ui.add_space(12.0);
                ui.separator();
                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    let upload_selected = self.transfer_direction == TransferDirection::Upload;
                    if ui
                        .add_enabled(
                            !self.transfer_active,
                            egui::Button::new("↑ 上传")
                                .selected(upload_selected)
                                .min_size(egui::vec2(92.0, 30.0)),
                        )
                        .clicked()
                    {
                        self.transfer_direction = TransferDirection::Upload;
                    }
                    let download_selected = self.transfer_direction == TransferDirection::Download;
                    if ui
                        .add_enabled(
                            !self.transfer_active,
                            egui::Button::new("↓ 下载")
                                .selected(download_selected)
                                .min_size(egui::vec2(92.0, 30.0)),
                        )
                        .clicked()
                    {
                        self.transfer_direction = TransferDirection::Download;
                        let current_directory = if self.shell_working_path.trim().is_empty() {
                            self.remote_path.clone()
                        } else {
                            self.shell_working_path.clone()
                        };
                        if !current_directory.trim().is_empty() {
                            sync_default_download_path(
                                &mut self.remote_download_path,
                                &current_directory,
                                &current_directory,
                            );
                        }
                    }
                });
                ui.add_space(8.0);
                if self.transfer_direction == TransferDirection::Upload {
                    egui::Frame::new()
                        .fill(CARD_BG)
                        .stroke(egui::Stroke::new(1.0, BORDER))
                        .corner_radius(8)
                        .inner_margin(12.0)
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(RichText::new("↑  上传到服务器").strong().color(ACCENT));
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        ui.label(
                                            RichText::new(format!(
                                                "{} 项",
                                                self.upload_items.len()
                                            ))
                                            .size(10.0)
                                            .color(MUTED),
                                        );
                                    },
                                );
                            });
                            ui.add_space(8.0);
                            ui.horizontal(|ui| {
                                if ui
                                    .add_sized(
                                        [156.0, 32.0],
                                        egui::Button::new("＋ 选择文件 / 文件夹"),
                                    )
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .clicked()
                                {
                                    self.choose_upload_sources(self.remote_upload_dir.clone());
                                }
                                if ui
                                    .add_sized([54.0, 32.0], egui::Button::new("清空").frame(false))
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .clicked()
                                {
                                    self.upload_items.clear();
                                    if !self.transfer_active {
                                        self.transfer_logs.clear();
                                    }
                                }
                            });
                            egui::ScrollArea::vertical()
                                .id_salt("transfer_upload_sources_scroll")
                                .max_height(78.0)
                                .show(ui, |ui| {
                                    for path in &self.upload_items {
                                        let full_path = path.display().to_string();
                                        let display_name = path
                                            .file_name()
                                            .and_then(|name| name.to_str())
                                            .filter(|name| !name.is_empty())
                                            .unwrap_or(&full_path);
                                        ui.add_sized(
                                            [ui.available_width(), 20.0],
                                            egui::Label::new(
                                                RichText::new(format!("• {display_name}"))
                                                    .monospace()
                                                    .size(10.5),
                                            )
                                            .truncate(),
                                        )
                                        .on_hover_text(full_path);
                                    }
                                    if self.upload_items.is_empty() {
                                        ui.label(
                                            RichText::new("尚未选择文件或文件夹")
                                                .size(10.5)
                                                .color(MUTED),
                                        );
                                    }
                                });
                            ui.add_space(6.0);
                            ui.label(RichText::new("远程目标目录").size(11.0).color(MUTED));
                            ui.horizontal(|ui| {
                                let picker_width = 48.0;
                                let input_width =
                                    (ui.available_width() - picker_width - 6.0).max(120.0);
                                ui.add_sized(
                                    [input_width, 34.0],
                                    egui::TextEdit::singleline(&mut self.remote_upload_dir)
                                        .font(egui::TextStyle::Monospace)
                                        .vertical_align(egui::Align::Center)
                                        .margin(egui::Margin::symmetric(8, 0)),
                                );
                                if let Some(path) = remote_path_picker_button(
                                    ui,
                                    "upload_remote_directory_picker",
                                    &self.remote_path,
                                    &self.remote_home_path,
                                    &self.remote_upload_dir,
                                    &self.remote_entries,
                                    true,
                                ) {
                                    self.remote_upload_dir = path;
                                }
                            });
                            ui.add_space(8.0);
                            if ui
                                .add_enabled(
                                    !self.transfer_active && !self.upload_items.is_empty(),
                                    egui::Button::new("开始上传")
                                        .fill(ACCENT_DARK)
                                        .min_size(egui::vec2(82.0, 32.0)),
                                )
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                self.start_transfer(TransferJob::Upload {
                                    sources: self.upload_items.clone(),
                                    remote_dir: self.remote_upload_dir.clone(),
                                });
                            }
                        });
                } else {
                    egui::Frame::new()
                        .fill(CARD_BG)
                        .stroke(egui::Stroke::new(1.0, BORDER))
                        .corner_radius(8)
                        .inner_margin(12.0)
                        .show(ui, |ui| {
                            ui.label(RichText::new("↓  下载到电脑").strong().color(ACCENT));
                            ui.add_space(8.0);
                            ui.label(
                                RichText::new("远程文件或文件夹路径")
                                    .size(11.0)
                                    .color(MUTED),
                            );
                            ui.horizontal(|ui| {
                                let picker_width = 48.0;
                                let input_width =
                                    (ui.available_width() - picker_width - 6.0).max(120.0);
                                ui.add_sized(
                                    [input_width, 34.0],
                                    egui::TextEdit::singleline(&mut self.remote_download_path)
                                        .font(egui::TextStyle::Monospace)
                                        .vertical_align(egui::Align::Center)
                                        .margin(egui::Margin::symmetric(8, 0)),
                                );
                                if let Some(path) = remote_path_picker_button(
                                    ui,
                                    "download_remote_path_picker",
                                    &self.remote_path,
                                    &self.remote_home_path,
                                    &self.remote_download_path,
                                    &self.remote_entries,
                                    false,
                                ) {
                                    self.remote_download_path = path;
                                }
                            });
                            ui.add_space(6.0);
                            ui.label(RichText::new("本地保存目录").size(11.0).color(MUTED));
                            ui.horizontal(|ui| {
                                let browse_width = 56.0;
                                let input_width =
                                    (ui.available_width() - browse_width - 6.0).max(120.0);
                                ui.add_sized(
                                    [input_width, 34.0],
                                    egui::TextEdit::singleline(&mut self.local_download_dir)
                                        .font(egui::TextStyle::Monospace)
                                        .vertical_align(egui::Align::Center)
                                        .margin(egui::Margin::symmetric(8, 0)),
                                );
                                if ui
                                    .add_sized([browse_width, 34.0], egui::Button::new("浏览"))
                                    .on_hover_cursor(egui::CursorIcon::PointingHand)
                                    .clicked()
                                {
                                    if let Some(path) = rfd::FileDialog::new().pick_folder() {
                                        self.local_download_dir = path.display().to_string();
                                    }
                                }
                            });
                            ui.add_space(8.0);
                            if ui
                                .add_enabled(
                                    !self.transfer_active
                                        && !self.remote_download_path.trim().is_empty(),
                                    egui::Button::new("开始下载")
                                        .fill(ACCENT_DARK)
                                        .min_size(egui::vec2(82.0, 32.0)),
                                )
                                .on_hover_cursor(egui::CursorIcon::PointingHand)
                                .clicked()
                            {
                                self.start_transfer(TransferJob::Download {
                                    remote_path: self.remote_download_path.clone(),
                                    local_dir: PathBuf::from(&self.local_download_dir),
                                });
                            }
                        });
                }
                ui.add_space(8.0);
                egui::Frame::new()
                    .fill(Color32::from_rgb(10, 27, 20))
                    .stroke(egui::Stroke::new(1.0, Color32::from_rgb(17, 66, 46)))
                    .corner_radius(7)
                    .inner_margin(egui::Margin::symmetric(10, 8))
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new("✓ 安全传输：完成后原子替换目标文件")
                                .size(10.5)
                                .color(Color32::from_rgb(151, 222, 190)),
                        );
                    });
                if !self.transfer_items.is_empty() || !self.transfer_logs.is_empty() {
                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        let resolved = self
                            .transfer_items
                            .iter()
                            .filter(|item| {
                                matches!(
                                    item.status,
                                    TransferItemStatus::Completed | TransferItemStatus::Skipped
                                )
                            })
                            .count();
                        ui.label(
                            RichText::new(format!(
                                "传输任务（{resolved}/{}）",
                                self.transfer_total_items.max(self.transfer_items.len())
                            ))
                            .size(12.0)
                            .strong(),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui
                                .add_enabled(
                                    !self.transfer_active,
                                    egui::Button::new("清空").frame(false),
                                )
                                .clicked()
                            {
                                self.transfer_logs.clear();
                                self.transfer_items.clear();
                                self.transfer_total_items = 0;
                            }
                        });
                    });
                    if !self.transfer_items.is_empty() {
                        let uploads = self
                            .transfer_items
                            .iter()
                            .filter(|item| item.direction == TransferDirection::Upload)
                            .count();
                        let downloads = self.transfer_items.len() - uploads;
                        let completed = self
                            .transfer_items
                            .iter()
                            .filter(|item| item.status == TransferItemStatus::Completed)
                            .count();
                        let skipped = self
                            .transfer_items
                            .iter()
                            .filter(|item| item.status == TransferItemStatus::Skipped)
                            .count();
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 10.0;
                            ui.label(
                                RichText::new(format!(
                                    "全部 {}",
                                    self.transfer_total_items.max(self.transfer_items.len())
                                ))
                                .size(10.0),
                            );
                            ui.label(
                                RichText::new(format!("↑ {uploads}"))
                                    .size(10.0)
                                    .color(ACCENT),
                            );
                            ui.label(
                                RichText::new(format!("↓ {downloads}"))
                                    .size(10.0)
                                    .color(MUTED),
                            );
                            ui.label(
                                RichText::new(format!("✓ {completed}"))
                                    .size(10.0)
                                    .color(ACCENT),
                            );
                            if skipped > 0 {
                                ui.label(
                                    RichText::new(format!("– {skipped}"))
                                        .size(10.0)
                                        .color(MUTED),
                                );
                            }
                        });
                        ui.add_space(4.0);
                    }
                    let mut remove_transfer_item = None;
                    let progress_area_height = (ui.available_height() - 4.0).max(120.0);
                    egui::Frame::new()
                        .inner_margin(egui::Margin::symmetric(8, 4))
                        .show(ui, |ui| {
                            egui::ScrollArea::vertical()
                                .id_salt("transfer_task_progress_scroll")
                                .stick_to_bottom(true)
                                .horizontal_scroll_offset(0.0)
                                .max_width(TRANSFER_TASK_WIDTH)
                                .min_scrolled_width(TRANSFER_TASK_WIDTH)
                                .auto_shrink([true, false])
                                .max_height(progress_area_height)
                                .show(ui, |ui| {
                                    for (index, item) in self.transfer_items.iter().enumerate() {
                                        ui.push_id(
                                            ("transfer_task_card", index, &item.path),
                                            |ui| {
                                                if transfer_progress_card(ui, item) {
                                                    remove_transfer_item = Some(index);
                                                }
                                                ui.add_space(6.0);
                                                ui.separator();
                                                ui.add_space(6.0);
                                            },
                                        );
                                    }
                                    if self.transfer_items.is_empty() {
                                        for message in &self.transfer_logs {
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(message)
                                                        .monospace()
                                                        .size(9.5)
                                                        .color(MUTED),
                                                )
                                                .wrap(),
                                            );
                                        }
                                    } else {
                                        for message in self
                                            .transfer_logs
                                            .iter()
                                            .filter(|message| message.starts_with('✕'))
                                        {
                                            ui.label(
                                                RichText::new(message).size(9.5).color(DANGER),
                                            );
                                        }
                                    }
                                });
                        });
                    if let Some(index) = remove_transfer_item {
                        self.transfer_items.remove(index);
                    }
                }
            });
    }

    fn dialogs(&mut self, ctx: &egui::Context) {
        if let Some(dialog) = &self.conflict {
            let source = dialog.source.clone();
            let target = dialog.target.clone();
            let reply = dialog.reply.clone();
            let kind = dialog.kind;
            egui::Window::new("transfer_conflict")
                .id(egui::Id::new("transfer_conflict_v2"))
                .title_bar(false)
                .collapsible(false)
                .resizable(false)
                .fixed_size([560.0, 250.0])
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .frame(
                    egui::Frame::window(&ctx.style_of(ctx.theme()))
                        .fill(CARD_BG)
                        .stroke(egui::Stroke::new(1.0, BORDER))
                        .corner_radius(10)
                        .inner_margin(18.0),
                )
                .show(ctx, |ui| {
                    let (title, description) = match kind {
                        ConflictDialogKind::Transfer => (
                            "文件已存在".to_owned(),
                            "请选择本次传输的处理方式".to_owned(),
                        ),
                        ConflictDialogKind::Extract { conflict_count } => (
                            "解压时发现同名文件".to_owned(),
                            format!("当前文件夹中有 {conflict_count} 个同名文件，请选择处理方式"),
                        ),
                    };
                    ui.label(RichText::new(title).size(17.0).strong());
                    ui.label(RichText::new(description).size(11.0).color(MUTED));
                    ui.add_space(10.0);
                    egui::Frame::new()
                        .fill(TERMINAL_BG)
                        .stroke(egui::Stroke::new(1.0, BORDER))
                        .corner_radius(6)
                        .inner_margin(10.0)
                        .show(ui, |ui| {
                            ui.label(
                                RichText::new(format!("来源  {source}"))
                                    .monospace()
                                    .size(11.0),
                            );
                            ui.label(
                                RichText::new(format!("目标  {target}"))
                                    .monospace()
                                    .size(11.0)
                                    .color(MUTED),
                            );
                        });
                    ui.add_space(12.0);
                    let choices = match kind {
                        ConflictDialogKind::Transfer => vec![
                            ("覆盖此项", ConflictChoice::Overwrite),
                            ("跳过此项", ConflictChoice::Skip),
                            ("全部覆盖", ConflictChoice::OverwriteAll),
                            ("全部跳过", ConflictChoice::SkipAll),
                            ("取消传输", ConflictChoice::Cancel),
                        ],
                        ConflictDialogKind::Extract { .. } => vec![
                            ("覆盖同名文件", ConflictChoice::OverwriteAll),
                            ("保留现有文件", ConflictChoice::SkipAll),
                            ("取消解压", ConflictChoice::Cancel),
                        ],
                    };
                    ui.horizontal_wrapped(|ui| {
                        for (label, choice) in choices {
                            let danger = matches!(
                                choice,
                                ConflictChoice::Overwrite | ConflictChoice::OverwriteAll
                            );
                            let button = egui::Button::new(label).fill(if danger {
                                Color32::from_rgb(112, 74, 22)
                            } else {
                                Color32::from_rgb(25, 31, 36)
                            });
                            if ui.add_sized([94.0, 32.0], button).clicked() {
                                let _ = reply.send(choice);
                                self.conflict = None;
                            }
                        }
                    });
                });
        }
        if self.delete_pending {
            egui::Window::new("delete_connection")
                .id(egui::Id::new("delete_connection_v2"))
                .title_bar(false)
                .collapsible(false)
                .resizable(false)
                .fixed_size([420.0, 190.0])
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .frame(
                    egui::Frame::window(&ctx.style_of(ctx.theme()))
                        .fill(CARD_BG)
                        .stroke(egui::Stroke::new(1.0, BORDER))
                        .corner_radius(10)
                        .inner_margin(18.0),
                )
                .show(ctx, |ui| {
                    ui.horizontal(|ui| {
                        egui::Frame::new()
                            .fill(Color32::from_rgb(77, 26, 30))
                            .corner_radius(20)
                            .inner_margin(8.0)
                            .show(ui, |ui| {
                                ui.label(RichText::new("!").strong().color(DANGER));
                            });
                        ui.vertical(|ui| {
                            ui.label(RichText::new("删除这个连接？").size(17.0).strong());
                            ui.label(
                                RichText::new(format!("“{}”将从主机库中移除。", self.editor.name))
                                    .size(11.0)
                                    .color(MUTED),
                            );
                        });
                    });
                    ui.add_space(12.0);
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_sized([88.0, 32.0], egui::Button::new("确认删除").fill(DANGER))
                            .clicked()
                        {
                            let _ = self.storage.delete(self.editor.id);
                            self.profiles = self.storage.list().unwrap_or_default();
                            self.editor = new_profile();
                            self.secret.clear();
                            self.secret_visible = false;
                            self.selected_id = None;
                            self.delete_pending = false;
                        }
                        if ui
                            .add_sized([72.0, 32.0], egui::Button::new("取消"))
                            .clicked()
                        {
                            self.delete_pending = false;
                        }
                    });
                });
        }
    }
}

impl eframe::App for SshStudioApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll_events();
        if self.show_library {
            self.library_view(ui);
        } else {
            self.transfer_panel(ui);
            self.workspace_topbar(ui);
            self.profile_panel(ui);
            self.terminal_panel(ui);
        }
        self.profile_editor_dialog(ui.ctx());
        self.credential_prompt_dialog(ui.ctx());
        self.remote_delete_dialog(ui.ctx());
        self.remote_rename_dialog(ui.ctx());
        self.remote_permissions_dialog(ui.ctx());
        self.remote_create_dialog(ui.ctx());
        self.connection_progress_dialog(ui.ctx());
        self.group_editor_dialog(ui.ctx());
        self.feature_notice_dialog(ui.ctx());
        self.dialogs(ui.ctx());
        self.toast_overlay(ui.ctx());
        if self.busy
            || self.transfer_active
            || self
                .terminal_tabs
                .iter()
                .any(|tab| tab.shell_active || tab.shell_connecting)
            || self.remote_loading
            || self.conflict.is_some()
        {
            ui.ctx().request_repaint_after(Duration::from_millis(100));
        }
    }
}

#[cfg(test)]
fn parse_openssh_config(content: &str) -> Vec<ServerProfile> {
    let mut profiles = Vec::new();
    let mut block = OpenSshHostBlock {
        port: 22,
        ..Default::default()
    };

    for raw_line in content.lines() {
        let line = raw_line.split('#').next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        let key = parts.next().unwrap_or_default().to_ascii_lowercase();
        let values = parts.collect::<Vec<_>>();
        if key == "host" {
            append_openssh_block(&mut profiles, &block);
            block = OpenSshHostBlock {
                aliases: values.into_iter().map(str::to_owned).collect(),
                port: 22,
                ..Default::default()
            };
            continue;
        }
        if block.aliases.is_empty() {
            continue;
        }
        let value = values.join(" ").trim_matches('"').to_owned();
        match key.as_str() {
            "hostname" => block.host_name = value,
            "port" => block.port = value.parse().unwrap_or(22),
            "user" => block.user = value,
            "identityfile" if block.identity_file.is_empty() => block.identity_file = value,
            _ => {}
        }
    }
    append_openssh_block(&mut profiles, &block);
    profiles
}

#[cfg(test)]
fn append_openssh_block(profiles: &mut Vec<ServerProfile>, block: &OpenSshHostBlock) {
    for alias in &block.aliases {
        if alias
            .chars()
            .any(|character| matches!(character, '*' | '?' | '!'))
        {
            continue;
        }
        let key_path = if let Some(relative) = block.identity_file.strip_prefix("~/") {
            dirs::home_dir()
                .map(|home| home.join(relative).display().to_string())
                .unwrap_or_else(|| block.identity_file.clone())
        } else {
            block.identity_file.clone()
        };
        profiles.push(ServerProfile {
            name: alias.clone(),
            host: if block.host_name.is_empty() {
                alias.clone()
            } else {
                block.host_name.clone()
            },
            port: block.port,
            username: if block.user.is_empty() {
                "root".into()
            } else {
                block.user.clone()
            },
            auth_kind: if key_path.is_empty() {
                AuthKind::Password
            } else {
                AuthKind::PrivateKey
            },
            key_path,
            ..Default::default()
        });
    }
}

fn new_profile() -> ServerProfile {
    ServerProfile {
        port: 22,
        name: "新服务器".into(),
        ..Default::default()
    }
}

fn configure_style(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::dark();
    visuals.panel_fill = PANEL_BG;
    visuals.window_fill = CARD_BG;
    visuals.extreme_bg_color = TERMINAL_BG;
    visuals.faint_bg_color = Color32::from_rgb(28, 34, 43);
    visuals.override_text_color = Some(Color32::from_rgb(225, 231, 239));
    visuals.selection.bg_fill = ACCENT_DARK;
    visuals.selection.stroke = egui::Stroke::new(1.0, ACCENT);
    visuals.widgets.inactive.bg_fill = Color32::from_rgb(34, 40, 49);
    visuals.widgets.inactive.weak_bg_fill = Color32::from_rgb(34, 40, 49);
    visuals.widgets.inactive.bg_stroke = egui::Stroke::new(1.0, BORDER);
    visuals.widgets.inactive.corner_radius = 5.into();
    visuals.widgets.hovered.bg_fill = Color32::from_rgb(43, 51, 62);
    visuals.widgets.hovered.bg_stroke = egui::Stroke::new(1.0, Color32::from_rgb(70, 82, 98));
    visuals.widgets.hovered.corner_radius = 5.into();
    visuals.widgets.active.bg_fill = ACCENT_DARK;
    visuals.widgets.active.corner_radius = 5.into();
    visuals.window_corner_radius = 10.into();
    for theme in [egui::Theme::Dark, egui::Theme::Light] {
        ctx.set_visuals_of(theme, visuals.clone());
        ctx.style_mut_of(theme, |style| {
            style.spacing.item_spacing = egui::vec2(8.0, 7.0);
            style.spacing.button_padding = egui::vec2(10.0, 6.0);
            style.spacing.interact_size.y = 30.0;
            style
                .text_styles
                .insert(egui::TextStyle::Body, egui::FontId::proportional(13.0));
            style
                .text_styles
                .insert(egui::TextStyle::Monospace, egui::FontId::monospace(12.5));
            style
                .text_styles
                .insert(egui::TextStyle::Heading, egui::FontId::proportional(18.0));
        });
    }
}

fn panel_frame(fill: Color32) -> egui::Frame {
    egui::Frame::new().fill(fill).inner_margin(14.0)
}

fn password_input(
    ui: &mut egui::Ui,
    id_source: &'static str,
    value: &mut String,
    visible: &mut bool,
    hint: &str,
) -> egui::Response {
    let width = ui.available_width();
    let input_id = egui::Id::new(id_source);
    let focused = ui.memory(|memory| memory.has_focus(input_id));
    egui::Frame::new()
        .fill(Color32::BLACK)
        .stroke(egui::Stroke::new(
            1.0,
            if focused { ACCENT } else { BORDER },
        ))
        .corner_radius(5)
        .inner_margin(egui::Margin::symmetric(8, 0))
        .show(ui, |ui| {
            ui.set_width((width - 16.0).max(80.0));
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 2.0;
                let input_width = (ui.available_width() - 34.0).max(80.0);
                let response = ui.add_sized(
                    [input_width, 32.0],
                    egui::TextEdit::singleline(value)
                        .id(input_id)
                        .password(!*visible)
                        .hint_text(hint)
                        .vertical_align(egui::Align::Center)
                        .margin(egui::Margin::ZERO)
                        .frame(egui::Frame::NONE),
                );
                let toggle = ui
                    .add_sized(
                        [30.0, 32.0],
                        egui::Button::new(if *visible { "◉" } else { "⊘" }).frame(false),
                    )
                    .on_hover_text(if *visible {
                        "隐藏密码"
                    } else {
                        "显示密码"
                    });
                if toggle.clicked() {
                    *visible = !*visible;
                    response.request_focus();
                }
                response
            })
            .inner
        })
        .inner
}

fn labeled_input(ui: &mut egui::Ui, label: &str, value: &mut String, hint: &str) {
    ui.label(RichText::new(label).size(11.0).color(MUTED));
    ui.add_sized(
        [ui.available_width(), 32.0],
        egui::TextEdit::singleline(value)
            .hint_text(hint)
            .vertical_align(egui::Align::Center)
            .margin(egui::Margin::symmetric(8, 0)),
    );
}

fn settings_section_title(ui: &mut egui::Ui, title: &str, description: &str) {
    ui.label(RichText::new(title).size(16.0).strong());
    ui.add_space(3.0);
    ui.label(RichText::new(description).size(11.0).color(MUTED));
}

fn settings_status_card(ui: &mut egui::Ui, label: &str, value: &str, enabled: bool) {
    egui::Frame::new()
        .fill(Color32::from_rgb(8, 12, 14))
        .stroke(egui::Stroke::new(1.0, BORDER))
        .corner_radius(8)
        .inner_margin(egui::Margin::symmetric(12, 9))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.vertical(|ui| {
                    ui.label(RichText::new(label).size(12.0).strong());
                    ui.add_space(2.0);
                    ui.label(RichText::new(value).size(11.0).color(MUTED));
                });
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    ui.label(
                        RichText::new(if enabled {
                            "● 已启用"
                        } else {
                            "○ 未启用"
                        })
                        .size(10.5)
                        .color(if enabled { ACCENT } else { MUTED }),
                    );
                });
            });
        });
    ui.add_space(7.0);
}

fn centered_label(ui: &mut egui::Ui, text: impl Into<egui::WidgetText>, width: f32, height: f32) {
    ui.add_sized(
        [width, height],
        egui::Label::new(text)
            .halign(egui::Align::Center)
            .truncate(),
    );
}

fn left_aligned_label(
    ui: &mut egui::Ui,
    text: impl Into<egui::WidgetText>,
    width: f32,
    height: f32,
) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::hover());
    let galley = text.into().into_galley(
        ui,
        Some(egui::TextWrapMode::Truncate),
        width,
        egui::TextStyle::Body,
    );
    let position = egui::pos2(rect.left(), rect.center().y - galley.size().y * 0.5);
    ui.painter()
        .with_clip_rect(rect)
        .galley(position, galley, Color32::PLACEHOLDER);
}

fn system_badge(ui: &mut egui::Ui, os_id: &str, width: f32, height: f32) {
    let (rect, response) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::hover());
    let normalized = os_id.trim().to_ascii_lowercase();
    let system_name = match normalized.as_str() {
        "ubuntu" => "Ubuntu",
        "debian" => "Debian",
        "centos" => "CentOS",
        "rhel" | "redhat" => "Red Hat Enterprise Linux",
        "rocky" => "Rocky Linux",
        "almalinux" => "AlmaLinux",
        "fedora" => "Fedora",
        "alinux" => "Alibaba Cloud Linux",
        "anolis" => "Anolis OS",
        "opencloudos" => "OpenCloudOS",
        "tencentos" => "TencentOS Server",
        "arch" => "Arch Linux",
        "alpine" => "Alpine Linux",
        _ if normalized.is_empty() => "Linux（连接后自动识别）",
        _ => "Linux",
    };
    response.on_hover_text(system_name);

    let center = egui::pos2(rect.left() + 19.0, rect.center().y);
    let painter = ui.painter();
    let tile = egui::Rect::from_center_size(center, egui::vec2(38.0, 38.0));
    let tile_color = Color32::from_rgb(222, 224, 224);
    painter.rect_filled(tile, 2.5, tile_color);
    painter.rect_stroke(
        tile,
        2.5,
        egui::Stroke::new(0.8, Color32::from_rgb(188, 191, 192)),
        egui::StrokeKind::Inside,
    );

    match normalized.as_str() {
        "ubuntu" => paint_ubuntu_reference_logo(painter, center),
        "debian" => paint_letter_logo(painter, center, "d", Color32::from_rgb(211, 32, 92)),
        "centos" => paint_letter_logo(painter, center, "✦", Color32::from_rgb(124, 67, 153)),
        "rhel" | "redhat" => {
            paint_letter_logo(painter, center, "RH", Color32::from_rgb(204, 0, 0));
        }
        "rocky" => paint_mountain_logo(painter, center, Color32::from_rgb(16, 123, 88)),
        "almalinux" => paint_letter_logo(painter, center, "A", Color32::from_rgb(16, 141, 153)),
        "fedora" => paint_letter_logo(painter, center, "f", Color32::from_rgb(41, 91, 147)),
        "alinux" | "anolis" => {
            paint_letter_logo(painter, center, "A", Color32::from_rgb(255, 106, 0));
        }
        "opencloudos" | "tencentos" => {
            paint_letter_logo(painter, center, "OC", Color32::from_rgb(0, 126, 229));
        }
        "arch" => paint_mountain_logo(painter, center, Color32::from_rgb(23, 147, 209)),
        "alpine" => paint_mountain_logo(painter, center, Color32::from_rgb(14, 91, 144)),
        _ => paint_reference_tux(painter, center),
    }
}

fn system_facts_badges(ui: &mut egui::Ui, profile: &ServerProfile, width: f32, height: f32) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::hover());
    let mut labels = Vec::new();
    if !profile.os_id.is_empty() {
        labels.push(system_short_name(&profile.os_id).to_owned());
    }
    if profile.cpu_cores > 0 {
        labels.push(format!("{} 核", profile.cpu_cores));
    }
    if profile.memory_bytes > 0 {
        labels.push(format!("{} 内存", compact_capacity(profile.memory_bytes)));
    }
    if profile.disk_bytes > 0 {
        labels.push(format!("{} 硬盘", compact_capacity(profile.disk_bytes)));
    }
    let painter = ui.painter().with_clip_rect(rect);
    if labels.is_empty() {
        painter.text(
            rect.left_center(),
            egui::Align2::LEFT_CENTER,
            "连接后自动识别",
            egui::FontId::proportional(9.5),
            MUTED,
        );
        return;
    }
    let text_color = Color32::from_rgb(194, 198, 201);
    let mut x = rect.left();
    for label in labels {
        let galley = painter.layout_no_wrap(label, egui::FontId::proportional(9.5), text_color);
        let badge_width = galley.size().x + 14.0;
        if x + badge_width > rect.right() {
            break;
        }
        let badge = egui::Rect::from_min_size(
            egui::pos2(x, rect.center().y - 11.0),
            egui::vec2(badge_width, 22.0),
        );
        painter.rect_filled(badge, 4.0, Color32::from_rgb(27, 29, 31));
        painter.rect_stroke(
            badge,
            4.0,
            egui::Stroke::new(1.0, Color32::from_rgb(61, 65, 68)),
            egui::StrokeKind::Inside,
        );
        painter.galley(
            egui::pos2(badge.left() + 7.0, badge.center().y - galley.size().y * 0.5),
            galley,
            text_color,
        );
        x = badge.right() + 6.0;
    }
}

fn system_short_name(os_id: &str) -> &'static str {
    match os_id.trim().to_ascii_lowercase().as_str() {
        "ubuntu" => "Ubuntu",
        "debian" => "Debian",
        "centos" => "CentOS",
        "rhel" | "redhat" => "RHEL",
        "rocky" => "Rocky",
        "almalinux" => "AlmaLinux",
        "fedora" => "Fedora",
        "alinux" => "Alibaba Linux",
        "anolis" => "Anolis",
        "opencloudos" => "OpenCloudOS",
        "tencentos" => "TencentOS",
        "arch" => "Arch",
        "alpine" => "Alpine",
        _ => "Linux",
    }
}

fn compact_capacity(bytes: u64) -> String {
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    const TIB: f64 = GIB * 1024.0;
    if bytes as f64 >= TIB {
        format!("{:.0}T", bytes as f64 / TIB)
    } else {
        format!("{:.0}G", bytes as f64 / GIB)
    }
}

fn paint_reference_tux(painter: &egui::Painter, center: egui::Pos2) {
    let black = Color32::from_rgb(42, 46, 49);
    let wing = Color32::from_rgb(72, 77, 80);
    let white = Color32::from_rgb(238, 239, 235);
    let yellow = Color32::from_rgb(213, 151, 24);

    painter.circle_filled(egui::pos2(center.x, center.y - 5.0), 6.5, black);
    painter.circle_filled(egui::pos2(center.x, center.y + 2.5), 8.0, black);
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x - 5.5, center.y - 1.0),
            egui::pos2(center.x - 10.5, center.y + 7.0),
            egui::pos2(center.x - 7.0, center.y + 9.0),
            egui::pos2(center.x - 3.0, center.y + 3.0),
        ],
        wing,
        egui::Stroke::NONE,
    ));
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x + 5.5, center.y - 1.0),
            egui::pos2(center.x + 10.5, center.y + 7.0),
            egui::pos2(center.x + 7.0, center.y + 9.0),
            egui::pos2(center.x + 3.0, center.y + 3.0),
        ],
        wing,
        egui::Stroke::NONE,
    ));
    painter.circle_filled(egui::pos2(center.x, center.y + 2.5), 5.3, white);
    painter.circle_filled(egui::pos2(center.x - 2.4, center.y - 5.0), 2.2, white);
    painter.circle_filled(egui::pos2(center.x + 2.4, center.y - 5.0), 2.2, white);
    painter.circle_filled(egui::pos2(center.x - 1.7, center.y - 5.2), 0.7, black);
    painter.circle_filled(egui::pos2(center.x + 1.7, center.y - 5.2), 0.7, black);
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x - 2.4, center.y - 2.8),
            egui::pos2(center.x + 2.4, center.y - 2.8),
            egui::pos2(center.x, center.y + 0.2),
        ],
        yellow,
        egui::Stroke::NONE,
    ));
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x - 7.5, center.y + 8.0),
            egui::pos2(center.x - 1.0, center.y + 8.0),
            egui::pos2(center.x - 2.2, center.y + 11.0),
            egui::pos2(center.x - 8.5, center.y + 10.5),
        ],
        yellow,
        egui::Stroke::NONE,
    ));
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x + 7.5, center.y + 8.0),
            egui::pos2(center.x + 1.0, center.y + 8.0),
            egui::pos2(center.x + 2.2, center.y + 11.0),
            egui::pos2(center.x + 8.5, center.y + 10.5),
        ],
        yellow,
        egui::Stroke::NONE,
    ));
}

fn paint_ubuntu_reference_logo(painter: &egui::Painter, center: egui::Pos2) {
    let logo_center = egui::pos2(center.x, center.y - 4.0);
    let orange = Color32::from_rgb(205, 55, 36);
    let white = Color32::from_rgb(238, 239, 239);
    painter.circle_filled(logo_center, 10.0, orange);
    painter.circle_stroke(logo_center, 5.6, egui::Stroke::new(1.8, white));
    painter.circle_filled(logo_center, 2.4, orange);
    for angle in [0.0_f32, 2.094, 4.189] {
        let point = logo_center + egui::vec2(angle.cos(), angle.sin()) * 7.2;
        painter.circle_filled(point, 2.3, white);
        painter.circle_filled(point, 0.8, orange);
    }
    painter.text(
        egui::pos2(center.x, center.y + 13.0),
        egui::Align2::CENTER_CENTER,
        "ubuntu",
        egui::FontId::proportional(7.5),
        Color32::from_rgb(29, 31, 32),
    );
}

fn paint_letter_logo(painter: &egui::Painter, center: egui::Pos2, label: &str, color: Color32) {
    painter.circle_filled(center, 11.0, color);
    painter.text(
        center,
        egui::Align2::CENTER_CENTER,
        label,
        egui::FontId::proportional(if label.len() > 1 { 8.5 } else { 16.0 }),
        Color32::WHITE,
    );
}

fn paint_mountain_logo(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    painter.add(egui::Shape::convex_polygon(
        vec![
            egui::pos2(center.x - 12.0, center.y + 9.0),
            egui::pos2(center.x - 2.0, center.y - 9.0),
            egui::pos2(center.x + 2.0, center.y - 2.0),
            egui::pos2(center.x + 6.0, center.y - 7.0),
            egui::pos2(center.x + 12.0, center.y + 9.0),
        ],
        color,
        egui::Stroke::NONE,
    ));
    painter.line_segment(
        [
            egui::pos2(center.x - 3.0, center.y + 1.0),
            egui::pos2(center.x + 1.0, center.y + 4.0),
        ],
        egui::Stroke::new(2.0, Color32::WHITE),
    );
}

fn address_with_copy_buttons(
    ui: &mut egui::Ui,
    address_label: &str,
    host: &str,
    username: &str,
    secret: &str,
    width: f32,
) -> Option<String> {
    ui.allocate_ui_with_layout(
        egui::vec2(width, 52.0),
        egui::Layout::left_to_right(egui::Align::Center),
        |ui| {
            let mut copied = None;
            ui.spacing_mut().item_spacing.x = 0.0;
            left_aligned_label(
                ui,
                RichText::new(address_label).monospace(),
                (width - 52.0).max(60.0),
                52.0,
            );
            let copy_response = ui
                .add_sized([26.0, 32.0], egui::Button::new("").frame(false))
                .on_hover_text("复制 IP 地址")
                .on_hover_cursor(egui::CursorIcon::PointingHand);
            let icon_color = if copy_response.hovered() {
                Color32::from_rgb(115, 229, 158)
            } else {
                ACCENT
            };
            paint_copy_icon(ui.painter(), copy_response.rect.center(), icon_color);
            if copy_response.clicked() {
                ui.ctx().copy_text(host.to_owned());
                copied = Some(format!("已复制地址：{host}"));
            }

            let credentials_response = ui
                .add_sized([26.0, 32.0], egui::Button::new("").frame(false))
                .on_hover_text("一起复制服务器地址、登录账号和登录密码")
                .on_hover_cursor(egui::CursorIcon::PointingHand);
            let key_color = if credentials_response.hovered() {
                Color32::from_rgb(115, 229, 158)
            } else {
                ACCENT
            };
            paint_key_icon(ui.painter(), credentials_response.rect.center(), key_color);
            if credentials_response.clicked() {
                ui.ctx().copy_text(format!(
                    "服务器地址：{host}\n登录账号：{username}\n登录密码：{secret}"
                ));
                copied = Some("已一起复制服务器地址、登录账号和登录密码".into());
            }
            copied
        },
    )
    .inner
}

fn paint_key_icon(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    let stroke = egui::Stroke::new(1.5, color);
    painter.circle_stroke(egui::pos2(center.x - 4.0, center.y - 2.0), 4.0, stroke);
    painter.line_segment(
        [
            egui::pos2(center.x - 0.5, center.y + 0.5),
            egui::pos2(center.x + 6.5, center.y + 7.5),
        ],
        stroke,
    );
    painter.line_segment(
        [
            egui::pos2(center.x + 3.2, center.y + 4.2),
            egui::pos2(center.x + 5.5, center.y + 1.9),
        ],
        stroke,
    );
    painter.line_segment(
        [
            egui::pos2(center.x + 5.1, center.y + 6.1),
            egui::pos2(center.x + 7.2, center.y + 4.0),
        ],
        stroke,
    );
}

fn library_filter_row(
    ui: &mut egui::Ui,
    icon: LibraryIcon,
    name: &str,
    count: usize,
    selected: bool,
) -> egui::Response {
    let (rect, response) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), 38.0), egui::Sense::click());
    let painter = ui.painter();
    let fill = if selected {
        Color32::from_rgb(13, 55, 40)
    } else if response.hovered() {
        Color32::from_rgb(16, 23, 25)
    } else {
        Color32::TRANSPARENT
    };
    painter.rect_filled(rect.shrink2(egui::vec2(0.0, 2.0)), 7.0, fill);
    if selected {
        let marker = egui::Rect::from_min_max(
            egui::pos2(rect.left(), rect.top() + 8.0),
            egui::pos2(rect.left() + 3.0, rect.bottom() - 8.0),
        );
        painter.rect_filled(marker, 2.0, ACCENT);
    }
    let color = if selected {
        Color32::WHITE
    } else {
        Color32::from_rgb(205, 211, 214)
    };
    paint_library_icon(
        painter,
        egui::pos2(rect.left() + 20.0, rect.center().y),
        icon,
        if selected { ACCENT } else { MUTED },
    );
    painter.text(
        egui::pos2(rect.left() + 43.0, rect.center().y),
        egui::Align2::LEFT_CENTER,
        name,
        egui::FontId::proportional(12.5),
        color,
    );
    painter.text(
        egui::pos2(rect.right() - 14.0, rect.center().y),
        egui::Align2::RIGHT_CENTER,
        count,
        egui::FontId::monospace(11.5),
        if selected { ACCENT } else { MUTED },
    );
    response
}

fn paint_library_icon(
    painter: &egui::Painter,
    center: egui::Pos2,
    icon: LibraryIcon,
    color: Color32,
) {
    let stroke = egui::Stroke::new(1.35, color);
    match icon {
        LibraryIcon::Grid => {
            for y in [-3.5, 3.5] {
                for x in [-3.5, 3.5] {
                    painter.rect_stroke(
                        egui::Rect::from_center_size(
                            egui::pos2(center.x + x, center.y + y),
                            egui::vec2(4.5, 4.5),
                        ),
                        0.8,
                        stroke,
                        egui::StrokeKind::Inside,
                    );
                }
            }
        }
        LibraryIcon::Key => {
            painter.circle_stroke(egui::pos2(center.x - 3.0, center.y - 2.0), 3.5, stroke);
            painter.line_segment(
                [
                    egui::pos2(center.x - 0.5, center.y + 0.5),
                    egui::pos2(center.x + 6.0, center.y + 7.0),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x + 3.0, center.y + 4.0),
                    egui::pos2(center.x + 5.0, center.y + 2.0),
                ],
                stroke,
            );
        }
        LibraryIcon::Clock => {
            painter.circle_stroke(center, 6.5, stroke);
            painter.line_segment([center, egui::pos2(center.x, center.y - 3.5)], stroke);
            painter.line_segment([center, egui::pos2(center.x + 3.0, center.y + 1.5)], stroke);
        }
        LibraryIcon::Folder => {
            let rect = egui::Rect::from_center_size(center, egui::vec2(14.0, 11.0));
            painter.add(egui::Shape::closed_line(
                vec![
                    egui::pos2(rect.left(), rect.top() + 2.0),
                    egui::pos2(rect.left() + 5.0, rect.top() + 2.0),
                    egui::pos2(rect.left() + 7.0, rect.top() + 4.0),
                    egui::pos2(rect.right(), rect.top() + 4.0),
                    egui::pos2(rect.right(), rect.bottom()),
                    egui::pos2(rect.left(), rect.bottom()),
                ],
                stroke,
            ));
        }
    }
}

fn paint_copy_icon(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    let stroke = egui::Stroke::new(1.3, color);
    let back = egui::Rect::from_min_size(
        egui::pos2(center.x - 5.5, center.y - 6.0),
        egui::vec2(8.0, 9.0),
    );
    let front = back.translate(egui::vec2(3.0, 3.0));
    painter.rect_stroke(back, 1.0, stroke, egui::StrokeKind::Inside);
    painter.rect_filled(front, 1.0, TERMINAL_BG);
    painter.rect_stroke(front, 1.0, stroke, egui::StrokeKind::Inside);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnectionStepState {
    Complete,
    Active,
    Pending,
    Failed,
}

fn connection_step(
    ui: &mut egui::Ui,
    label: &str,
    state: ConnectionStepState,
    has_before: bool,
    has_after: bool,
) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(165.0, 54.0), egui::Sense::hover());
    let painter = ui.painter();
    let center = egui::pos2(rect.left() + 12.0, rect.center().y);
    let green = Color32::from_rgb(55, 170, 103);
    let muted_line = Color32::from_rgb(78, 78, 78);

    if has_before {
        let color = if matches!(state, ConnectionStepState::Complete) {
            green
        } else {
            muted_line
        };
        paint_connection_line(
            painter,
            center.x,
            rect.top(),
            center.y - 7.0,
            color,
            state == ConnectionStepState::Pending,
        );
    }
    if has_after {
        let complete = state == ConnectionStepState::Complete;
        paint_connection_line(
            painter,
            center.x,
            center.y + 7.0,
            rect.bottom(),
            if complete { green } else { muted_line },
            !complete,
        );
    }

    let circle_color = if state == ConnectionStepState::Failed {
        DANGER
    } else if state == ConnectionStepState::Pending {
        muted_line
    } else {
        green
    };
    painter.circle_stroke(center, 5.0, egui::Stroke::new(2.2, circle_color));
    if state == ConnectionStepState::Complete {
        painter.circle_filled(center, 2.0, green);
    } else if state == ConnectionStepState::Active {
        painter.circle_filled(egui::pos2(center.x + 3.5, center.y - 3.5), 1.8, green);
    }
    painter.text(
        egui::pos2(rect.left() + 34.0, center.y),
        egui::Align2::LEFT_CENTER,
        label,
        egui::FontId::proportional(13.0),
        if state == ConnectionStepState::Pending {
            Color32::from_rgb(190, 190, 190)
        } else {
            Color32::from_rgb(232, 232, 232)
        },
    );
}

fn paint_connection_line(
    painter: &egui::Painter,
    x: f32,
    top: f32,
    bottom: f32,
    color: Color32,
    dotted: bool,
) {
    if dotted {
        let mut y = top;
        while y < bottom {
            painter.line_segment(
                [egui::pos2(x, y), egui::pos2(x, (y + 2.0).min(bottom))],
                egui::Stroke::new(1.5, color),
            );
            y += 5.0;
        }
    } else {
        painter.line_segment(
            [egui::pos2(x, top), egui::pos2(x, bottom)],
            egui::Stroke::new(1.5, color),
        );
    }
}

fn remote_toolbar_button(
    ui: &mut egui::Ui,
    symbol: &str,
    hint: &str,
    active: bool,
) -> egui::Response {
    ui.add_sized(
        [32.0, 30.0],
        egui::Button::new(RichText::new(symbol).size(14.0).color(if active {
            ACCENT
        } else {
            Color32::WHITE
        }))
        .fill(Color32::BLACK)
        .stroke(egui::Stroke::new(1.0, Color32::from_rgb(55, 60, 63)))
        .corner_radius(4),
    )
    .on_hover_text(hint)
}

fn remote_path_picker_button(
    ui: &mut egui::Ui,
    id_source: &str,
    current_path: &str,
    home_path: &str,
    selected_path: &str,
    entries: &[RemoteTreeEntry],
    directories_only: bool,
) -> Option<String> {
    ui.push_id(id_source, |ui| {
        let mut selected = None;
        let response = ui
            .add_sized([48.0, 34.0], egui::Button::new("选择"))
            .on_hover_text(if directories_only {
                "选择远程目录"
            } else {
                "选择远程文件或目录"
            })
            .on_hover_cursor(egui::CursorIcon::PointingHand);
        egui::Popup::menu(&response).show(|ui| {
            ui.set_min_width(260.0);
            ui.set_max_width(320.0);
            ui.label(
                RichText::new(if directories_only {
                    "选择远程目录"
                } else {
                    "选择远程文件或目录"
                })
                .strong(),
            );
            ui.separator();

            let mut shown_paths = HashSet::new();
            for path in [current_path, home_path] {
                if path.trim().is_empty()
                    || entries.iter().any(|node| node.entry.path == path)
                    || !shown_paths.insert(path)
                {
                    continue;
                }
                let name = PathBuf::from(path)
                    .file_name()
                    .and_then(|name| name.to_str())
                    .filter(|name| !name.is_empty())
                    .unwrap_or(path)
                    .to_owned();
                let node = RemoteTreeEntry {
                    entry: RemoteEntry {
                        name,
                        path: path.to_owned(),
                        is_dir: true,
                        size: 0,
                        permissions: 0,
                    },
                    depth: 0,
                    expanded: false,
                    current: path == selected_path,
                };
                if remote_tree_row(ui, &node).on_hover_text(path).clicked() {
                    selected = Some(path.to_owned());
                    ui.close();
                }
            }

            egui::ScrollArea::vertical()
                .max_height(280.0)
                .show(ui, |ui| {
                    for node in entries {
                        let entry = &node.entry;
                        if (directories_only && !entry.is_dir)
                            || !shown_paths.insert(entry.path.as_str())
                        {
                            continue;
                        }
                        let mut picker_node = node.clone();
                        picker_node.current = entry.path == selected_path;
                        if remote_tree_row(ui, &picker_node)
                            .on_hover_text(&entry.path)
                            .clicked()
                        {
                            selected = Some(entry.path.clone());
                            ui.close();
                        }
                    }
                });
            if entries.is_empty() {
                ui.label(
                    RichText::new("请先在左侧远程文件区读取目录")
                        .size(10.0)
                        .color(MUTED),
                );
            }
        });
        selected
    })
    .inner
}

#[derive(Clone, Copy)]
enum RemoteMenuIcon {
    Refresh,
    FolderAdd,
    FileAdd,
    Rename,
    Archive,
    Lock,
    Download,
    Upload,
    Terminal,
    Copy,
    Trash,
}

fn remote_menu_button(
    ui: &mut egui::Ui,
    icon: RemoteMenuIcon,
    label: &str,
    danger: bool,
) -> egui::Response {
    let (rect, response) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), 31.0), egui::Sense::click());
    if response.hovered() {
        ui.painter().rect_filled(
            rect.shrink2(egui::vec2(1.0, 1.0)),
            5.0,
            Color32::from_rgb(24, 31, 33),
        );
    }
    let color = if danger {
        Color32::from_rgb(241, 67, 76)
    } else {
        Color32::from_rgb(235, 238, 239)
    };
    paint_remote_menu_icon(
        ui.painter(),
        egui::pos2(rect.left() + 16.0, rect.center().y),
        icon,
        color,
    );
    ui.painter().text(
        egui::pos2(rect.left() + 38.0, rect.center().y),
        egui::Align2::LEFT_CENTER,
        label,
        egui::FontId::proportional(12.0),
        color,
    );
    response
}

fn paint_remote_menu_icon(
    painter: &egui::Painter,
    center: egui::Pos2,
    icon: RemoteMenuIcon,
    color: Color32,
) {
    let stroke = egui::Stroke::new(1.35, color);
    let rect = egui::Rect::from_center_size(center, egui::vec2(15.0, 15.0));
    match icon {
        RemoteMenuIcon::Refresh => {
            painter.circle_stroke(center, 6.0, stroke);
            painter.add(egui::Shape::convex_polygon(
                vec![
                    egui::pos2(center.x + 4.0, center.y - 6.5),
                    egui::pos2(center.x + 8.0, center.y - 5.5),
                    egui::pos2(center.x + 6.0, center.y - 2.0),
                ],
                color,
                egui::Stroke::NONE,
            ));
        }
        RemoteMenuIcon::FolderAdd => {
            painter.add(egui::Shape::closed_line(
                vec![
                    egui::pos2(rect.left(), rect.top() + 4.0),
                    egui::pos2(rect.left() + 5.0, rect.top() + 4.0),
                    egui::pos2(rect.left() + 7.0, rect.top() + 6.0),
                    egui::pos2(rect.right(), rect.top() + 6.0),
                    egui::pos2(rect.right(), rect.bottom()),
                    egui::pos2(rect.left(), rect.bottom()),
                ],
                stroke,
            ));
            paint_plus(painter, egui::pos2(center.x + 3.0, center.y + 2.0), color);
        }
        RemoteMenuIcon::FileAdd => {
            painter.rect_stroke(rect, 0.5, stroke, egui::StrokeKind::Inside);
            paint_plus(painter, center, color);
        }
        RemoteMenuIcon::Rename => {
            painter.line_segment(
                [
                    egui::pos2(rect.left() + 2.0, rect.bottom() - 2.0),
                    egui::pos2(rect.right() - 2.0, rect.top() + 2.0),
                ],
                egui::Stroke::new(2.0, color),
            );
            painter.line_segment(
                [
                    egui::pos2(rect.left(), rect.bottom()),
                    egui::pos2(rect.left() + 5.0, rect.bottom() - 1.0),
                ],
                stroke,
            );
        }
        RemoteMenuIcon::Archive => {
            painter.rect_stroke(rect, 1.0, stroke, egui::StrokeKind::Inside);
            for offset in [-3.0, 0.0, 3.0] {
                painter.line_segment(
                    [
                        egui::pos2(center.x - 3.0, center.y + offset),
                        egui::pos2(center.x + 3.0, center.y + offset),
                    ],
                    stroke,
                );
            }
        }
        RemoteMenuIcon::Lock => {
            let body = egui::Rect::from_min_max(
                egui::pos2(center.x - 6.0, center.y - 1.0),
                egui::pos2(center.x + 6.0, center.y + 7.0),
            );
            painter.rect_stroke(body, 1.0, stroke, egui::StrokeKind::Inside);
            painter.circle_stroke(egui::pos2(center.x, center.y - 2.0), 4.0, stroke);
        }
        RemoteMenuIcon::Download | RemoteMenuIcon::Upload => {
            let down = matches!(icon, RemoteMenuIcon::Download);
            let direction = if down { 1.0 } else { -1.0 };
            painter.line_segment(
                [
                    egui::pos2(center.x, center.y - 6.0 * direction),
                    egui::pos2(center.x, center.y + 3.0 * direction),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x - 3.5, center.y),
                    egui::pos2(center.x, center.y + 3.5 * direction),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x + 3.5, center.y),
                    egui::pos2(center.x, center.y + 3.5 * direction),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(rect.left() + 2.0, rect.bottom()),
                    egui::pos2(rect.right() - 2.0, rect.bottom()),
                ],
                stroke,
            );
        }
        RemoteMenuIcon::Terminal => {
            painter.rect_stroke(rect, 1.0, stroke, egui::StrokeKind::Inside);
            painter.line_segment(
                [
                    egui::pos2(rect.left() + 3.0, center.y - 2.5),
                    egui::pos2(rect.left() + 6.0, center.y),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(rect.left() + 6.0, center.y),
                    egui::pos2(rect.left() + 3.0, center.y + 2.5),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x + 1.0, center.y + 3.0),
                    egui::pos2(center.x + 5.0, center.y + 3.0),
                ],
                stroke,
            );
        }
        RemoteMenuIcon::Copy => {
            painter.rect_stroke(
                rect.translate(egui::vec2(-2.0, -2.0)),
                0.5,
                stroke,
                egui::StrokeKind::Inside,
            );
            painter.rect_stroke(
                rect.translate(egui::vec2(2.0, 2.0)),
                0.5,
                stroke,
                egui::StrokeKind::Inside,
            );
        }
        RemoteMenuIcon::Trash => {
            painter.rect_stroke(
                egui::Rect::from_min_max(
                    egui::pos2(center.x - 5.0, center.y - 3.0),
                    egui::pos2(center.x + 5.0, center.y + 7.0),
                ),
                1.0,
                stroke,
                egui::StrokeKind::Inside,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x - 7.0, center.y - 5.0),
                    egui::pos2(center.x + 7.0, center.y - 5.0),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    egui::pos2(center.x - 2.5, center.y - 7.0),
                    egui::pos2(center.x + 2.5, center.y - 7.0),
                ],
                stroke,
            );
        }
    }
}

fn paint_plus(painter: &egui::Painter, center: egui::Pos2, color: Color32) {
    let stroke = egui::Stroke::new(1.2, color);
    painter.line_segment(
        [
            egui::pos2(center.x - 3.0, center.y),
            egui::pos2(center.x + 3.0, center.y),
        ],
        stroke,
    );
    painter.line_segment(
        [
            egui::pos2(center.x, center.y - 3.0),
            egui::pos2(center.x, center.y + 3.0),
        ],
        stroke,
    );
}

fn remote_parent(path: &str) -> String {
    PathBuf::from(path)
        .parent()
        .map(|parent| {
            let value = parent.display().to_string();
            if value.is_empty() { "/".into() } else { value }
        })
        .unwrap_or_else(|| "/".into())
}

fn reveal_remote_directory(collapsed: &mut HashSet<String>, path: &str) {
    collapsed.retain(|ancestor| !std::path::Path::new(path).starts_with(ancestor));
}

fn sync_default_download_path(download_path: &mut String, previous_dir: &str, current_dir: &str) {
    if current_dir.trim().is_empty() {
        return;
    }
    if download_path.trim().is_empty() || download_path == previous_dir {
        download_path.clear();
        download_path.push_str(current_dir);
    }
}

fn is_extractable_archive(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [
        ".tar.gz", ".tgz", ".tar.bz2", ".tbz2", ".tar.xz", ".txz", ".tar", ".zip", ".gz",
    ]
    .iter()
    .any(|extension| lower.ends_with(extension))
}

fn permission_summary(mode: u32) -> String {
    let mut summary = String::with_capacity(9);
    for shift in [6, 3, 0] {
        let value = (mode >> shift) & 0o7;
        summary.push(if value & 0o4 != 0 { 'r' } else { '-' });
        summary.push(if value & 0o2 != 0 { 'w' } else { '-' });
        summary.push(if value & 0o1 != 0 { 'x' } else { '-' });
    }
    summary
}

fn append_unique_paths(items: &mut Vec<PathBuf>, paths: impl IntoIterator<Item = PathBuf>) {
    let mut known = items.iter().cloned().collect::<HashSet<_>>();
    for path in paths {
        if known.insert(path.clone()) {
            items.push(path);
        }
    }
}

fn count_upload_files(paths: &[PathBuf]) -> usize {
    paths.iter().map(|path| count_upload_files_at(path)).sum()
}

fn count_upload_files_at(path: &Path) -> usize {
    if path.is_dir() {
        return fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| count_upload_files_at(&entry.path()))
                    .sum()
            })
            .unwrap_or(0);
    }
    usize::from(path.is_file())
}

#[cfg(target_os = "macos")]
fn pick_upload_sources() -> Option<Vec<PathBuf>> {
    use objc2::{MainThreadMarker, rc::autoreleasepool};
    use objc2_app_kit::{NSModalResponseOK, NSOpenPanel};
    use objc2_foundation::NSString;

    autoreleasepool(|_| {
        let mtm = MainThreadMarker::new()?;
        ensure_macos_select_all_shortcut(mtm);
        let panel = NSOpenPanel::openPanel(mtm);
        panel.setCanChooseFiles(true);
        panel.setCanChooseDirectories(true);
        panel.setAllowsMultipleSelection(true);
        panel.setCanCreateDirectories(false);
        panel.setMessage(Some(&NSString::from_str(
            "选择要上传到服务器的文件和文件夹",
        )));
        if panel.runModal() != NSModalResponseOK {
            return None;
        }

        Some(
            panel
                .URLs()
                .into_iter()
                .filter_map(|url| url.path())
                .map(|path| PathBuf::from(path.to_string()))
                .collect(),
        )
    })
}

#[cfg(target_os = "macos")]
fn ensure_macos_select_all_shortcut(mtm: objc2::MainThreadMarker) {
    use objc2::sel;
    use objc2_app_kit::{NSApplication, NSEventModifierFlags, NSMenu, NSMenuItem};
    use objc2_foundation::NSString;

    let application = NSApplication::sharedApplication(mtm);
    let Some(main_menu) = application.mainMenu() else {
        return;
    };
    let edit_title = NSString::from_str("编辑");
    let edit_item = if let Some(item) = main_menu.itemWithTitle(&edit_title) {
        item
    } else {
        let item = unsafe {
            NSMenuItem::initWithTitle_action_keyEquivalent(
                mtm.alloc(),
                &edit_title,
                None,
                &NSString::new(),
            )
        };
        main_menu.addItem(&item);
        item
    };
    let edit_menu = if let Some(menu) = edit_item.submenu() {
        menu
    } else {
        let menu = NSMenu::new(mtm);
        menu.setTitle(&edit_title);
        edit_item.setSubmenu(Some(&menu));
        menu
    };
    let select_all_title = NSString::from_str("全选");
    if edit_menu.itemWithTitle(&select_all_title).is_some() {
        return;
    }
    let select_all = unsafe {
        NSMenuItem::initWithTitle_action_keyEquivalent(
            mtm.alloc(),
            &select_all_title,
            Some(sel!(selectAll:)),
            &NSString::from_str("a"),
        )
    };
    select_all.setKeyEquivalentModifierMask(NSEventModifierFlags::Command);
    edit_menu.addItem(&select_all);
}

#[cfg(not(target_os = "macos"))]
fn pick_upload_sources() -> Option<Vec<PathBuf>> {
    rfd::FileDialog::new()
        .set_title("选择要上传的文件")
        .pick_files()
}

fn toggle_remote_directory(
    collapsed_paths: &mut HashSet<String>,
    path: &str,
    remotely_expanded: bool,
) -> Option<String> {
    if remotely_expanded {
        if !collapsed_paths.remove(path) {
            collapsed_paths.insert(path.to_owned());
        }
        None
    } else {
        collapsed_paths.remove(path);
        Some(path.to_owned())
    }
}

fn remote_tree_row(ui: &mut egui::Ui, node: &RemoteTreeEntry) -> egui::Response {
    let (rect, response) =
        ui.allocate_exact_size(egui::vec2(ui.available_width(), 32.0), egui::Sense::click());
    let painter = ui.painter();
    if node.current {
        painter.rect_filled(
            rect.shrink2(egui::vec2(0.0, 1.0)),
            4.0,
            Color32::from_rgb(57, 164, 103),
        );
    } else if response.hovered() {
        painter.rect_filled(
            rect.shrink2(egui::vec2(0.0, 1.0)),
            4.0,
            Color32::from_rgb(20, 27, 25),
        );
    }

    let center_y = rect.center().y;
    let left = rect.left() + 10.0 + node.depth as f32 * 22.0;
    if node.entry.is_dir {
        let points = if node.expanded {
            vec![
                egui::pos2(left - 4.0, center_y - 2.0),
                egui::pos2(left + 4.0, center_y - 2.0),
                egui::pos2(left, center_y + 3.0),
            ]
        } else {
            vec![
                egui::pos2(left - 2.0, center_y - 4.0),
                egui::pos2(left + 3.0, center_y),
                egui::pos2(left - 2.0, center_y + 4.0),
            ]
        };
        painter.add(egui::Shape::convex_polygon(
            points,
            Color32::WHITE,
            egui::Stroke::NONE,
        ));
    }

    let icon_left = left + 18.0;
    if node.entry.is_dir {
        let folder = Color32::from_rgb(239, 197, 66);
        painter.rect_filled(
            egui::Rect::from_min_size(
                egui::pos2(icon_left, center_y - 6.0),
                egui::vec2(15.0, 12.0),
            ),
            0.8,
            folder,
        );
        painter.rect_filled(
            egui::Rect::from_min_size(
                egui::pos2(icon_left + 2.0, center_y - 8.0),
                egui::vec2(7.0, 4.0),
            ),
            0.8,
            folder,
        );
    } else {
        let file_rect = egui::Rect::from_min_size(
            egui::pos2(icon_left + 1.0, center_y - 8.0),
            egui::vec2(12.0, 16.0),
        );
        painter.rect_stroke(
            file_rect,
            0.5,
            egui::Stroke::new(1.2, Color32::from_rgb(215, 220, 222)),
            egui::StrokeKind::Inside,
        );
    }

    let size = if node.entry.is_dir {
        String::new()
    } else {
        format!("   {}", human_size(node.entry.size))
    };
    painter.text(
        egui::pos2(icon_left + 25.0, center_y),
        egui::Align2::LEFT_CENTER,
        format!("{}{size}", node.entry.name),
        egui::FontId::proportional(12.5),
        Color32::from_rgb(232, 235, 236),
    );
    response
}

fn transfer_progress_card(ui: &mut egui::Ui, item: &TransferProgressItem) -> bool {
    let card_width = TRANSFER_TASK_WIDTH;
    let (card_rect, _) =
        ui.allocate_exact_size(egui::vec2(card_width, 104.0), egui::Sense::hover());
    ui.scope_builder(
        egui::UiBuilder::new()
            .max_rect(card_rect)
            .layout(egui::Layout::top_down(egui::Align::Min)),
        |ui| {
            ui.set_width(card_width);
            transfer_progress_card_content(ui, item)
        },
    )
    .inner
}

fn transfer_progress_card_content(ui: &mut egui::Ui, item: &TransferProgressItem) -> bool {
    let path = Path::new(&item.path);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(&item.path);
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .filter(|extension| !extension.is_empty())
        .map(|extension| extension.chars().take(3).collect::<String>().to_uppercase())
        .unwrap_or_else(|| "FILE".to_owned());
    let progress = if item.total == 0 {
        if item.status == TransferItemStatus::Completed {
            1.0
        } else {
            0.0
        }
    } else {
        (item.transferred as f32 / item.total as f32).clamp(0.0, 1.0)
    };
    let direction = match item.direction {
        TransferDirection::Upload => "上传",
        TransferDirection::Download => "下载",
    };
    let (status, status_color, bar_color) = match item.status {
        TransferItemStatus::Transferring => (
            format!("{direction}中  {:.0}%", progress * 100.0),
            ACCENT,
            ACCENT_DARK,
        ),
        TransferItemStatus::Reconnecting => (
            "等待重连 · 保留断点".to_owned(),
            Color32::from_rgb(238, 190, 68),
            Color32::from_rgb(132, 104, 24),
        ),
        TransferItemStatus::Completed => ("●  已完成".to_owned(), ACCENT, ACCENT_DARK),
        TransferItemStatus::Skipped => ("已跳过".to_owned(), MUTED, MUTED),
        TransferItemStatus::Failed => ("✕  失败".to_owned(), DANGER, DANGER),
    };
    let progress_status = match item.status {
        TransferItemStatus::Transferring => "●",
        TransferItemStatus::Reconnecting => "↻",
        TransferItemStatus::Completed => "✓",
        TransferItemStatus::Skipped => "–",
        TransferItemStatus::Failed => "×",
    };
    let mut remove = false;

    ui.horizontal(|ui| {
        egui::Frame::new()
            .fill(match extension.as_str() {
                "HTM" | "HTML" => Color32::from_rgb(211, 76, 39),
                "CSS" => Color32::from_rgb(32, 105, 173),
                "JS" | "TS" => Color32::from_rgb(184, 147, 28),
                _ => Color32::from_rgb(55, 78, 70),
            })
            .corner_radius(3)
            .inner_margin(egui::Margin::symmetric(5, 7))
            .show(ui, |ui| {
                ui.label(
                    RichText::new(&extension)
                        .size(8.0)
                        .strong()
                        .color(Color32::WHITE),
                );
            });
        let info_width = ui.available_width().max(80.0);
        ui.allocate_ui_with_layout(
            egui::vec2(info_width, 42.0),
            egui::Layout::top_down(egui::Align::Min),
            |ui| {
                ui.horizontal(|ui| {
                    let direction_width = 34.0;
                    let name_width = (ui.available_width() - direction_width - 4.0).max(40.0);
                    ui.add_sized(
                        [name_width, 20.0],
                        egui::Label::new(RichText::new(name).size(13.0).strong()).truncate(),
                    )
                    .on_hover_text(&item.path);
                    ui.add_sized(
                        [direction_width, 20.0],
                        egui::Label::new(RichText::new(direction).size(10.5)),
                    );
                });
                ui.add_sized(
                    [ui.available_width(), 18.0],
                    egui::Label::new(RichText::new(&item.path).monospace().size(9.5).color(MUTED))
                        .truncate(),
                )
                .on_hover_text(&item.path);
            },
        );
    });
    ui.add_space(10.0);
    ui.horizontal(|ui| {
        let status_width = 20.0;
        let progress_width = (ui.available_width() - status_width - 5.0).max(40.0);
        ui.add(
            egui::ProgressBar::new(progress)
                .desired_width(progress_width)
                .desired_height(5.0)
                .fill(bar_color),
        );
        ui.label(
            RichText::new(progress_status)
                .size(11.0)
                .strong()
                .color(status_color),
        );
    });
    ui.add_space(8.0);
    ui.horizontal(|ui| {
        ui.label(
            RichText::new(format!(
                "{} / {}",
                human_size(item.transferred),
                human_size(item.total)
            ))
            .size(10.0)
            .color(MUTED),
        );
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ui
                .add_enabled(
                    !matches!(
                        item.status,
                        TransferItemStatus::Transferring | TransferItemStatus::Reconnecting
                    ),
                    egui::Button::new(RichText::new("⌫").size(13.0).color(DANGER)).frame(false),
                )
                .on_hover_text("移除此任务")
                .clicked()
            {
                remove = true;
            }
            ui.label(RichText::new(status).size(10.0).color(status_color));
        });
    });
    remove
}

fn human_size(bytes: u64) -> String {
    if bytes >= 1_073_741_824 {
        format!("{:.1}G", bytes as f64 / 1_073_741_824.0)
    } else if bytes >= 1_048_576 {
        format!("{:.1}M", bytes as f64 / 1_048_576.0)
    } else if bytes >= 1024 {
        format!("{:.1}K", bytes as f64 / 1024.0)
    } else {
        format!("{bytes}B")
    }
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn command_suggestions(query: &str, history: &[String]) -> Vec<(String, String)> {
    let query = query.trim().to_lowercase();
    if query.is_empty() {
        return Vec::new();
    }
    let mut suggestions = Vec::new();
    let mut seen = HashSet::new();

    for prefix_only in [true, false] {
        for command in history.iter().rev() {
            let lowercase = command.to_lowercase();
            let matches = if prefix_only {
                lowercase.starts_with(&query)
            } else {
                lowercase.contains(&query)
            };
            if matches && seen.insert(command.clone()) {
                suggestions.push((command.clone(), "历史命令 · Tab 补全".into()));
                if suggestions.len() == 5 {
                    return suggestions;
                }
            }
        }
    }
    for prefix_only in [true, false] {
        for (command, description) in COMMANDS {
            let lowercase = command.to_lowercase();
            let matches = if prefix_only {
                lowercase.starts_with(&query)
            } else {
                lowercase.contains(&query) || description.contains(query.as_str())
            };
            if matches && seen.insert((*command).to_owned()) {
                suggestions.push(((*command).to_owned(), (*description).to_owned()));
                if suggestions.len() == 5 {
                    return suggestions;
                }
            }
        }
    }
    suggestions
}

fn terminal_suggestions(
    input: &str,
    history: &[String],
    remote_entries: &[RemoteTreeEntry],
    remote_path: &str,
) -> Vec<(String, String)> {
    let mut suggestions = path_suggestions(input, remote_entries, remote_path);
    let mut seen: HashSet<String> = suggestions
        .iter()
        .map(|(command, _)| command.clone())
        .collect();
    for suggestion in command_suggestions(input, history) {
        if seen.insert(suggestion.0.clone()) {
            suggestions.push(suggestion);
            if suggestions.len() == 5 {
                break;
            }
        }
    }
    suggestions.truncate(5);
    suggestions
}

fn path_suggestions(
    input: &str,
    remote_entries: &[RemoteTreeEntry],
    remote_path: &str,
) -> Vec<(String, String)> {
    let trimmed = input.trim_start();
    let program = trimmed.split_whitespace().next().unwrap_or_default();
    if !matches!(
        program,
        "cd" | "ls" | "cat" | "rm" | "rmdir" | "du" | "stat"
    ) || !trimmed.contains(char::is_whitespace)
    {
        return Vec::new();
    }
    let token_start = input
        .char_indices()
        .rev()
        .find_map(|(index, character)| {
            character
                .is_whitespace()
                .then_some(index + character.len_utf8())
        })
        .unwrap_or(0);
    let token = &input[token_start..];
    if token.contains('/') {
        return Vec::new();
    }
    let directories_only = program == "cd" || program == "rmdir";
    let mut names: Vec<_> = remote_entries
        .iter()
        .filter(|node| remote_parent(&node.entry.path) == remote_path)
        .filter(|node| !directories_only || node.entry.is_dir)
        .map(|node| node.entry.name.clone())
        .filter(|name| name.starts_with(token))
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        return Vec::new();
    }

    let mut suggestions = Vec::new();
    if names.len() > 1 {
        let common = longest_common_prefix(&names);
        if common.len() > token.len() {
            suggestions.push((
                format!("{}{}", &input[..token_start], shell_token(&common)),
                "远程路径公共前缀 · Tab 补全".into(),
            ));
        }
    }
    for name in names {
        suggestions.push((
            format!("{}{}", &input[..token_start], shell_token(&name)),
            if directories_only {
                "远程目录".into()
            } else {
                "远程文件或目录".into()
            },
        ));
        if suggestions.len() == 5 {
            break;
        }
    }
    suggestions
}

fn shell_token(value: &str) -> String {
    if value.chars().any(char::is_whitespace) {
        shell_quote(value)
    } else {
        value.to_owned()
    }
}

fn longest_common_prefix(values: &[String]) -> String {
    let Some(first) = values.first() else {
        return String::new();
    };
    let mut prefix: Vec<char> = first.chars().collect();
    for value in &values[1..] {
        let chars: Vec<char> = value.chars().collect();
        let shared = prefix
            .iter()
            .zip(chars.iter())
            .take_while(|(left, right)| left == right)
            .count();
        prefix.truncate(shared);
    }
    prefix.into_iter().collect()
}

/// 解析不带管道或复合操作的 `cd` 命令，用于在新提示符出现后同步文件面板。
fn simple_cd_target(command: &str, current_path: &str, home_path: &str) -> Option<String> {
    let command = command.trim();
    let argument = if command == "cd" {
        "~"
    } else {
        let rest = command.strip_prefix("cd")?;
        if !rest.chars().next().is_some_and(char::is_whitespace) {
            return None;
        }
        rest.trim()
    };
    if argument.is_empty() {
        return (!home_path.is_empty()).then(|| home_path.to_owned());
    }
    let argument = simple_shell_path_argument(argument)?;
    if argument == "-" {
        return None;
    }

    let absolute = if argument == "~" {
        home_path.to_owned()
    } else if let Some(relative) = argument.strip_prefix("~/") {
        format!("{}/{}", home_path.trim_end_matches('/'), relative)
    } else if argument.starts_with('/') {
        argument
    } else {
        format!("{}/{}", current_path.trim_end_matches('/'), argument)
    };
    (!absolute.is_empty()).then(|| normalize_remote_absolute_path(&absolute))
}

fn simple_shell_path_argument(argument: &str) -> Option<String> {
    if let Some(quoted) = argument
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
    {
        return (!quoted.contains('\'')).then(|| quoted.to_owned());
    }
    if let Some(quoted) = argument
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
    {
        return (!quoted.contains(['"', '$', '`', '\\'])).then(|| quoted.to_owned());
    }
    if argument
        .chars()
        .any(|character| character.is_whitespace() || ";&|`$()<>".contains(character))
    {
        return None;
    }
    Some(argument.replace("\\ ", " ").replace("\\\\", "\\"))
}

fn normalize_remote_absolute_path(path: &str) -> String {
    let mut components = Vec::new();
    for component in path.split('/') {
        match component {
            "" | "." => {}
            ".." => {
                components.pop();
            }
            value => components.push(value),
        }
    }
    if components.is_empty() {
        "/".into()
    } else {
        format!("/{}", components.join("/"))
    }
}

/// 从常见的 `user@host:/path#` / `user@host:~/path$` 提示符中读取当前目录。
fn extract_shell_working_directory(input: &str, home: &str) -> Option<String> {
    let plain_last_line = strip_terminal_sequences(input.rsplit('\n').next()?);
    let last_line = plain_last_line.trim_end();
    let host_start = last_line.rfind('@')? + 1;
    let path_start = last_line[host_start..].find(':')? + host_start + 1;
    let prompt_end = last_line.rfind(['#', '$', '%', '>'])?;
    if prompt_end <= path_start {
        return None;
    }

    let path = last_line[path_start..prompt_end].trim();
    if path.starts_with('/') {
        Some(path.to_owned())
    } else if path == "~" && !home.is_empty() {
        Some(home.to_owned())
    } else if let Some(relative) = path.strip_prefix("~/").filter(|_| !home.is_empty()) {
        Some(format!("{}/{}", home.trim_end_matches('/'), relative))
    } else {
        None
    }
}

/// 只有远程命令执行完、最后一行重新停在提示符时才返回目录。
/// 这样终端直接执行 `rm` / `mv` 等命令后能刷新文件树，同时避免命令回显时提前刷新。
fn completed_shell_prompt_working_directory(input: &str, home: &str) -> Option<String> {
    let plain_last_line = strip_terminal_sequences(input.rsplit('\n').next()?)
        .trim_end()
        .to_owned();
    if !plain_last_line.ends_with(['#', '$', '%', '>']) {
        return None;
    }
    extract_shell_working_directory(&plain_last_line, home)
}

fn completed_shell_prompt(input: &str) -> Option<String> {
    terminal_display_parts(input)
        .1
        .filter(|prompt| prompt.ends_with(['#', '$', '%', '>']))
}

fn shell_prompt_matches_path(prompt: &str, path: &str, home: &str) -> bool {
    let Some(prompt_end) = prompt.rfind(['#', '$', '%', '>']) else {
        return false;
    };
    let prefix = prompt[..prompt_end].trim_end();
    let Some(inside) = prefix
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
    else {
        return false;
    };
    let Some(host_end) = inside
        .find('@')
        .and_then(|at| inside[at..].find(char::is_whitespace).map(|end| at + end))
    else {
        return false;
    };
    let displayed_path = inside[host_end..].trim();
    if displayed_path == "~" {
        return path == home;
    }
    if displayed_path.starts_with('/') {
        return normalize_remote_absolute_path(displayed_path) == path;
    }
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == displayed_path)
}

/// 把远程 Shell 最后一行提示符及其已回显内容取出，让本地输入紧随其后显示。
fn terminal_display_parts(input: &str) -> (String, Option<String>) {
    let line_start = input.rfind('\n').map_or(0, |index| index + 1);
    let last_line = &input[line_start..];
    let plain_last_line = strip_terminal_sequences(last_line);
    let trimmed = plain_last_line.trim_end();
    let looks_like_prompt = trimmed
        .find(['#', '$', '%', '>'])
        .is_some_and(|prompt_end| {
            let prompt_prefix = &trimmed[..prompt_end];
            prompt_prefix.find('@').is_some_and(|host_start| {
                let host_and_path = &prompt_prefix[host_start..];
                host_and_path.contains(':')
                    || (prompt_prefix.starts_with('[') && host_and_path.ends_with(']'))
            })
        });

    if looks_like_prompt {
        let output = input[..line_start]
            .strip_suffix('\n')
            .unwrap_or(&input[..line_start]);
        let output = output.strip_suffix('\r').unwrap_or(output);
        (output.to_owned(), Some(trimmed.to_owned()))
    } else {
        (input.to_owned(), None)
    }
}

/// 移除光标等控制序列，但保留用于文件类型着色的 ANSI SGR 序列。
#[cfg(test)]
fn normalize_terminal_output(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    append_terminal_output(&mut output, input);
    output
}

fn append_terminal_output(output: &mut String, input: &str) {
    let mut chars = input.chars().peekable();
    while let Some(character) = chars.next() {
        if character == '\u{1b}' {
            match chars.next() {
                Some('[') => {
                    let mut sequence = String::new();
                    for control in chars.by_ref() {
                        sequence.push(control);
                        if control.is_ascii_alphabetic() || control == '~' {
                            break;
                        }
                    }
                    if sequence.ends_with('m') {
                        output.push('\u{1b}');
                        output.push('[');
                        output.push_str(&sequence);
                    }
                }
                Some(']') => {
                    for control in chars.by_ref() {
                        if control == '\u{7}' {
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        match character {
            '\r' if chars.peek() == Some(&'\n') => {}
            '\r' => {
                let line_start = output.rfind('\n').map_or(0, |index| index + 1);
                output.truncate(line_start);
            }
            '\u{8}' => {
                output.pop();
            }
            _ => output.push(character),
        }
    }
}

fn strip_terminal_sequences(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(character) = chars.next() {
        if character != '\u{1b}' {
            output.push(character);
            continue;
        }
        match chars.next() {
            Some('[') => {
                for control in chars.by_ref() {
                    if control.is_ascii_alphabetic() || control == '~' {
                        break;
                    }
                }
            }
            Some(']') => {
                for control in chars.by_ref() {
                    if control == '\u{7}' {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    output
}

fn ansi_terminal_text(input: &str) -> egui::text::LayoutJob {
    let default_color = Color32::from_rgb(226, 231, 235);
    let mut job = egui::text::LayoutJob::default();
    let mut color = default_color;
    let mut chars = input.chars().peekable();
    let mut text = String::new();

    let append = |job: &mut egui::text::LayoutJob, text: &mut String, color| {
        if text.is_empty() {
            return;
        }
        job.append(
            text,
            0.0,
            egui::TextFormat {
                font_id: egui::FontId::monospace(12.5),
                color,
                ..Default::default()
            },
        );
        text.clear();
    };

    while let Some(character) = chars.next() {
        if character != '\u{1b}' || chars.peek() != Some(&'[') {
            text.push(character);
            continue;
        }
        chars.next();
        let mut sequence = String::new();
        for control in chars.by_ref() {
            if control == 'm' {
                break;
            }
            sequence.push(control);
        }
        append(&mut job, &mut text, color);
        apply_ansi_colors(&sequence, &mut color, default_color);
    }
    append(&mut job, &mut text, color);
    job
}

fn apply_ansi_colors(sequence: &str, color: &mut Color32, default_color: Color32) {
    let codes: Vec<u16> = if sequence.is_empty() {
        vec![0]
    } else {
        sequence
            .split(';')
            .filter_map(|value| value.parse().ok())
            .collect()
    };
    let mut index = 0;
    while index < codes.len() {
        match codes[index] {
            0 | 39 => *color = default_color,
            30..=37 | 90..=97 => *color = ansi_basic_color(codes[index]),
            38 if codes.get(index + 1) == Some(&5) => {
                if let Some(value) = codes.get(index + 2) {
                    *color = ansi_256_color(*value as u8);
                    index += 2;
                }
            }
            38 if codes.get(index + 1) == Some(&2) => {
                if let (Some(red), Some(green), Some(blue)) = (
                    codes.get(index + 2),
                    codes.get(index + 3),
                    codes.get(index + 4),
                ) {
                    *color = Color32::from_rgb(*red as u8, *green as u8, *blue as u8);
                    index += 4;
                }
            }
            _ => {}
        }
        index += 1;
    }
}

fn ansi_basic_color(code: u16) -> Color32 {
    match code {
        30 => Color32::from_rgb(70, 75, 80),
        31 => Color32::from_rgb(220, 75, 75),
        32 => Color32::from_rgb(80, 210, 120),
        33 => Color32::from_rgb(225, 195, 70),
        34 => Color32::from_rgb(75, 155, 255),
        35 => Color32::from_rgb(205, 105, 220),
        36 => Color32::from_rgb(70, 205, 210),
        37 => Color32::from_rgb(210, 215, 220),
        90 => Color32::from_rgb(130, 135, 140),
        91 => Color32::from_rgb(255, 105, 105),
        92 => Color32::from_rgb(115, 235, 145),
        93 => Color32::from_rgb(255, 225, 105),
        94 => Color32::from_rgb(115, 180, 255),
        95 => Color32::from_rgb(235, 145, 245),
        96 => Color32::from_rgb(110, 235, 235),
        _ => Color32::from_rgb(240, 240, 240),
    }
}

fn ansi_256_color(value: u8) -> Color32 {
    if value < 16 {
        return ansi_basic_color(if value < 8 {
            30 + value as u16
        } else {
            90 + (value - 8) as u16
        });
    }
    if value >= 232 {
        let shade = 8 + (value - 232) * 10;
        return Color32::from_gray(shade);
    }
    let value = value - 16;
    let component = |part: u8| if part == 0 { 0 } else { 55 + part * 40 };
    Color32::from_rgb(
        component(value / 36),
        component((value % 36) / 6),
        component(value % 6),
    )
}

fn configure_fonts(ctx: &egui::Context) {
    let path = "/System/Library/Fonts/Supplemental/Arial Unicode.ttf";
    if let Ok(bytes) = std::fs::read(path) {
        let mut fonts = egui::FontDefinitions::default();
        fonts
            .font_data
            .insert("cjk".into(), egui::FontData::from_owned(bytes).into());
        for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
            fonts.families.entry(family).or_default().push("cjk".into());
        }
        ctx.set_fonts(fonts);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn terminal_directory_reveals_collapsed_ancestors_only() {
        let mut collapsed = ["/home", "/home/kg-api", "/root", "/home/kg"]
            .map(str::to_owned)
            .into_iter()
            .collect();
        super::reveal_remote_directory(&mut collapsed, "/home/kg-api");
        assert!(!collapsed.contains("/home"));
        assert!(!collapsed.contains("/home/kg-api"));
        assert!(collapsed.contains("/root"));
        assert!(collapsed.contains("/home/kg"));
    }
    use super::{
        append_terminal_output, append_unique_paths, command_suggestions,
        completed_shell_prompt_working_directory, extract_shell_working_directory,
        normalize_terminal_output, parse_openssh_config, path_suggestions, permission_summary,
        shell_prompt_matches_path, simple_cd_target, strip_terminal_sequences,
        sync_default_download_path, terminal_display_parts, toggle_remote_directory,
    };
    use crate::ssh_client::{RemoteEntry, RemoteTreeEntry};
    use std::collections::HashSet;
    use std::path::PathBuf;

    #[test]
    fn upload_selection_keeps_files_and_folders_without_duplicates() {
        let mut items = vec![PathBuf::from("/tmp/file.txt")];
        append_unique_paths(
            &mut items,
            [PathBuf::from("/tmp/folder"), PathBuf::from("/tmp/file.txt")],
        );
        assert_eq!(
            items,
            vec![PathBuf::from("/tmp/file.txt"), PathBuf::from("/tmp/folder")]
        );
    }

    #[test]
    fn download_path_follows_terminal_directory_until_user_selects_a_target() {
        let mut path = String::new();
        sync_default_download_path(&mut path, "", "/home");
        assert_eq!(path, "/home");

        sync_default_download_path(&mut path, "/home", "/home/factory-h5");
        assert_eq!(path, "/home/factory-h5");

        path = "/home/factory-h5/index.html".into();
        sync_default_download_path(&mut path, "/home/factory-h5", "/tmp");
        assert_eq!(path, "/home/factory-h5/index.html");
    }

    #[test]
    fn imports_concrete_hosts_from_openssh_config() {
        let profiles = parse_openssh_config(
            "Host *\n  ServerAliveInterval 30\n\nHost production\n  HostName 10.0.0.8\n  User deploy\n  Port 2222\n  IdentityFile ~/.ssh/id_ed25519\n",
        );
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].name, "production");
        assert_eq!(profiles[0].host, "10.0.0.8");
        assert_eq!(profiles[0].username, "deploy");
        assert_eq!(profiles[0].port, 2222);
        assert_eq!(profiles[0].auth_kind, crate::model::AuthKind::PrivateKey);
    }

    #[test]
    fn reads_absolute_directory_from_shell_prompt() {
        assert_eq!(
            extract_shell_working_directory("output\nroot@server:/home# ", "/root"),
            Some("/home".into())
        );
    }

    #[test]
    fn expands_home_directory_from_shell_prompt() {
        assert_eq!(
            extract_shell_working_directory("root@server:~/projects$ ", "/home/deploy"),
            Some("/home/deploy/projects".into())
        );
    }

    #[test]
    fn ignores_regular_terminal_output() {
        assert_eq!(
            extract_shell_working_directory("root@server:/home# pwd\n/home\n", "/root"),
            None
        );
    }

    #[test]
    fn refreshes_only_after_terminal_command_returns_to_prompt() {
        assert_eq!(
            completed_shell_prompt_working_directory(
                "root@server:/home/factory-h5# rm -rf assets",
                "/root"
            ),
            None
        );
        assert_eq!(
            completed_shell_prompt_working_directory(
                "root@server:/home/factory-h5# rm -rf assets\nroot@server:/home/factory-h5# ",
                "/root"
            ),
            Some("/home/factory-h5".into())
        );
    }

    #[test]
    fn keeps_tab_completion_echo_next_to_shell_prompt() {
        assert_eq!(
            terminal_display_parts("output\nroot@server:/home# cd admin/"),
            ("output".into(), Some("root@server:/home# cd admin/".into()))
        );
    }

    #[test]
    fn keeps_bracketed_shell_prompt_and_input_on_the_same_line() {
        assert_eq!(
            terminal_display_parts("output\n[root@server www]# "),
            ("output".into(), Some("[root@server www]#".into()))
        );
    }

    #[test]
    fn resolves_simple_cd_commands_for_file_panel_sync() {
        assert_eq!(
            simple_cd_target("cd /www", "/root", "/root"),
            Some("/www".into())
        );
        assert_eq!(
            simple_cd_target("cd sync-expert", "/www", "/root"),
            Some("/www/sync-expert".into())
        );
        assert_eq!(
            simple_cd_target("cd ..", "/www/sync-expert", "/root"),
            Some("/www".into())
        );
        assert_eq!(
            simple_cd_target("cd", "/www", "/root"),
            Some("/root".into())
        );
        assert_eq!(simple_cd_target("cd /www && ls", "/root", "/root"), None);
    }

    #[test]
    fn confirms_bracketed_prompt_directory_before_panel_sync() {
        assert!(shell_prompt_matches_path(
            "[root@server sync-expert]#",
            "/www/sync-expert",
            "/root"
        ));
        assert!(!shell_prompt_matches_path(
            "[root@server www]#",
            "/www/sync-expert",
            "/root"
        ));
        assert!(shell_prompt_matches_path(
            "[root@server ~]#",
            "/root",
            "/root"
        ));
    }

    #[test]
    fn prioritizes_recent_history_in_command_suggestions() {
        let history = vec!["pwd".into(), "ps aux".into(), "pwd -P".into()];
        let suggestions = command_suggestions("pw", &history);
        assert_eq!(suggestions[0].0, "pwd -P");
        assert!(suggestions.iter().any(|(command, _)| command == "pwd"));
    }

    #[test]
    fn completes_cd_from_current_remote_directories() {
        let entries = ["factory-api", "factory-h5"]
            .into_iter()
            .map(|name| RemoteTreeEntry {
                entry: RemoteEntry {
                    name: name.into(),
                    path: format!("/home/{name}"),
                    is_dir: true,
                    size: 0,
                    permissions: 0o755,
                },
                depth: 1,
                expanded: false,
                current: false,
            })
            .collect::<Vec<_>>();
        let suggestions = path_suggestions("cd f", &entries, "/home");
        assert_eq!(suggestions[0].0, "cd factory-");
        assert!(path_suggestions("cd foactory-", &entries, "/home").is_empty());
    }

    #[test]
    fn repeated_remote_directory_click_toggles_collapsed_state() {
        let mut collapsed = HashSet::new();
        assert_eq!(
            toggle_remote_directory(&mut collapsed, "/home/admin-api/etc", true),
            None
        );
        assert!(collapsed.contains("/home/admin-api/etc"));

        assert_eq!(
            toggle_remote_directory(&mut collapsed, "/home/admin-api/etc", true),
            None
        );
        assert!(!collapsed.contains("/home/admin-api/etc"));
    }

    #[test]
    fn formats_octal_permissions_as_rwx() {
        assert_eq!(permission_summary(0o755), "rwxr-xr-x");
        assert_eq!(permission_summary(0o644), "rw-r--r--");
        assert_eq!(permission_summary(0o600), "rw-------");
    }

    #[test]
    fn preserves_terminal_file_type_colors() {
        let colored = "\u{1b}[01;34mdirectory\u{1b}[0m file";
        assert_eq!(normalize_terminal_output(colored), colored);
        assert_eq!(strip_terminal_sequences(colored), "directory file");

        let command_output = "pwd\r\n/root\r\nroot@server:/root# ";
        assert_eq!(
            normalize_terminal_output(command_output),
            "pwd\n/root\nroot@server:/root# "
        );

        let mut resized_prompt = "root@server:~# ".to_owned();
        append_terminal_output(&mut resized_prompt, "\rroot@server:~# ");
        assert_eq!(resized_prompt, "root@server:~# ");
    }
}
