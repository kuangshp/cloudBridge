use std::path::PathBuf;

#[derive(Clone, Debug, Default)]
pub struct ServerProfile {
    pub id: i64,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub auth_kind: AuthKind,
    pub key_path: String,
    pub group_name: String,
    pub remark: String,
    pub last_connected_at: String,
    pub os_id: String,
    pub cpu_cores: u32,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuthKind {
    #[default]
    Password,
    PrivateKey,
}

impl AuthKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Password => "password",
            Self::PrivateKey => "private_key",
        }
    }

    pub fn from_str(value: &str) -> Self {
        if value == "private_key" {
            Self::PrivateKey
        } else {
            Self::Password
        }
    }
}

#[derive(Clone, Debug)]
pub enum TransferJob {
    Upload {
        sources: Vec<PathBuf>,
        remote_dir: String,
    },
    Download {
        remote_path: String,
        local_dir: PathBuf,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictChoice {
    Overwrite,
    Skip,
    OverwriteAll,
    SkipAll,
    Cancel,
}
