use crate::model::{AuthKind, ServerProfile};
use anyhow::{Context, Result};
use rusqlite::{Connection, params};
use std::path::PathBuf;

pub struct Storage {
    conn: Connection,
}

impl Storage {
    pub fn open() -> Result<Self> {
        let dir = dirs::data_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("RustSSHStudio");
        std::fs::create_dir_all(&dir).context("无法创建应用数据目录")?;
        let conn = Connection::open(dir.join("servers.db")).context("无法打开 SQLite")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS server_profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                host TEXT NOT NULL,
                port INTEGER NOT NULL DEFAULT 22,
                username TEXT NOT NULL,
                auth_kind TEXT NOT NULL,
                key_path TEXT NOT NULL DEFAULT '',
                secret TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );",
        )?;
        // 兼容旧版本数据库：重复添加字段时忽略 SQLite 返回的 duplicate column 错误。
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN group_name TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN last_connected_at TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN secret TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN os_id TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN cpu_cores INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN memory_bytes INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN disk_bytes INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE server_profiles ADD COLUMN remark TEXT NOT NULL DEFAULT ''",
            [],
        );
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS server_groups (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );",
        )?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS command_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                profile_id INTEGER NOT NULL,
                command TEXT NOT NULL,
                use_count INTEGER NOT NULL DEFAULT 1,
                last_used_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(profile_id, command)
            );",
        )?;
        Ok(Self { conn })
    }

    pub fn list(&self) -> Result<Vec<ServerProfile>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,name,host,port,username,auth_kind,key_path,group_name,last_connected_at,os_id,cpu_cores,memory_bytes,disk_bytes,remark FROM server_profiles ORDER BY name",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ServerProfile {
                id: row.get(0)?,
                name: row.get(1)?,
                host: row.get(2)?,
                port: row.get::<_, i64>(3)? as u16,
                username: row.get(4)?,
                auth_kind: AuthKind::from_str(&row.get::<_, String>(5)?),
                key_path: row.get(6)?,
                group_name: row.get(7)?,
                last_connected_at: row.get(8)?,
                os_id: row.get(9)?,
                cpu_cores: row.get::<_, i64>(10)?.max(0) as u32,
                memory_bytes: row.get::<_, i64>(11)?.max(0) as u64,
                disk_bytes: row.get::<_, i64>(12)?.max(0) as u64,
                remark: row.get(13)?,
            })
        })?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn save(&self, profile: &mut ServerProfile, secret: &str) -> Result<()> {
        if profile.id == 0 {
            self.conn.execute(
                "INSERT INTO server_profiles(name,host,port,username,auth_kind,key_path,group_name,remark,secret) VALUES(?,?,?,?,?,?,?,?,?)",
                params![profile.name, profile.host, profile.port, profile.username, profile.auth_kind.as_str(), profile.key_path, profile.group_name, profile.remark, secret],
            )?;
            profile.id = self.conn.last_insert_rowid();
        } else {
            self.conn.execute(
                "UPDATE server_profiles SET name=?,host=?,port=?,username=?,auth_kind=?,key_path=?,group_name=?,remark=?,secret=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",
                params![profile.name, profile.host, profile.port, profile.username, profile.auth_kind.as_str(), profile.key_path, profile.group_name, profile.remark, secret, profile.id],
            )?;
        }
        Ok(())
    }

    pub fn secret(&self, id: i64) -> String {
        self.conn
            .query_row(
                "SELECT secret FROM server_profiles WHERE id=?",
                [id],
                |row| row.get(0),
            )
            .unwrap_or_default()
    }

    pub fn save_secret(&self, id: i64, secret: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE server_profiles SET secret=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",
            params![secret, id],
        )?;
        Ok(())
    }

    pub fn delete(&self, id: i64) -> Result<()> {
        self.conn
            .execute("DELETE FROM server_profiles WHERE id=?", [id])?;
        Ok(())
    }

    pub fn groups(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT name FROM server_groups
             UNION SELECT group_name FROM server_profiles WHERE group_name <> ''
             ORDER BY name",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn create_group(&self, name: &str) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO server_groups(name) VALUES(?)",
            [name.trim()],
        )?;
        Ok(())
    }

    pub fn mark_connected(&self, id: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE server_profiles SET last_connected_at=CURRENT_TIMESTAMP WHERE id=?",
            [id],
        )?;
        Ok(())
    }

    pub fn update_system_facts(
        &self,
        id: i64,
        os_id: &str,
        cpu_cores: u32,
        memory_bytes: u64,
        disk_bytes: u64,
    ) -> Result<()> {
        let memory_bytes = i64::try_from(memory_bytes).unwrap_or(i64::MAX);
        let disk_bytes = i64::try_from(disk_bytes).unwrap_or(i64::MAX);
        self.conn.execute(
            "UPDATE server_profiles SET os_id=?,cpu_cores=?,memory_bytes=?,disk_bytes=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",
            params![os_id, cpu_cores, memory_bytes, disk_bytes, id],
        )?;
        Ok(())
    }

    pub fn command_history(&self, profile_id: i64) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT command FROM command_history
             WHERE profile_id=?
             ORDER BY last_used_at ASC, id ASC",
        )?;
        let rows = stmt.query_map([profile_id], |row| row.get::<_, String>(0))?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn record_command(&self, profile_id: i64, command: &str) -> Result<()> {
        let command = command.trim();
        if profile_id == 0 || command.is_empty() {
            return Ok(());
        }
        self.conn.execute(
            "INSERT INTO command_history(profile_id,command) VALUES(?,?)
             ON CONFLICT(profile_id,command) DO UPDATE SET
                use_count=use_count+1,
                last_used_at=CURRENT_TIMESTAMP",
            params![profile_id, command],
        )?;
        self.conn.execute(
            "DELETE FROM command_history
             WHERE profile_id=? AND id NOT IN (
                SELECT id FROM command_history WHERE profile_id=?
                ORDER BY last_used_at DESC, id DESC LIMIT 200
             )",
            params![profile_id, profile_id],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory_storage() -> Storage {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE server_profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                host TEXT NOT NULL,
                port INTEGER NOT NULL,
                username TEXT NOT NULL,
                auth_kind TEXT NOT NULL,
                key_path TEXT NOT NULL,
                group_name TEXT NOT NULL,
                last_connected_at TEXT NOT NULL DEFAULT '',
                os_id TEXT NOT NULL DEFAULT '',
                cpu_cores INTEGER NOT NULL DEFAULT 0,
                memory_bytes INTEGER NOT NULL DEFAULT 0,
                disk_bytes INTEGER NOT NULL DEFAULT 0,
                remark TEXT NOT NULL DEFAULT '',
                secret TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE command_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                profile_id INTEGER NOT NULL,
                command TEXT NOT NULL,
                use_count INTEGER NOT NULL DEFAULT 1,
                last_used_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(profile_id, command)
            );",
        )
        .unwrap();
        Storage { conn }
    }

    #[test]
    fn saves_and_updates_profile_secret() {
        let storage = memory_storage();
        let mut profile = ServerProfile {
            name: "test".into(),
            host: "127.0.0.1".into(),
            username: "root".into(),
            port: 22,
            remark: "生产环境".into(),
            ..Default::default()
        };

        storage.save(&mut profile, "first-secret").unwrap();
        assert_eq!(storage.secret(profile.id), "first-secret");
        assert_eq!(storage.list().unwrap()[0].remark, "生产环境");

        profile.remark = "已修改备注".into();
        storage.save(&mut profile, "first-secret").unwrap();
        assert_eq!(storage.list().unwrap()[0].remark, "已修改备注");

        storage.save_secret(profile.id, "updated-secret").unwrap();
        assert_eq!(storage.secret(profile.id), "updated-secret");
    }

    #[test]
    fn remembers_commands_without_duplicates() {
        let storage = memory_storage();
        storage.record_command(7, "pwd").unwrap();
        storage.record_command(7, "ls -lah").unwrap();
        storage.record_command(7, "pwd").unwrap();

        let history = storage.command_history(7).unwrap();
        assert_eq!(history.len(), 2);
        assert!(history.contains(&"pwd".to_owned()));
        assert!(history.contains(&"ls -lah".to_owned()));
    }
}
