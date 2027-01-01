use crate::error::{CoreError, CoreResult};
use crate::model::*;
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
}

impl Storage {
    pub fn open(db_path: impl AsRef<Path>) -> CoreResult<Self> {
        let path = db_path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        Self::init_conn(conn)
    }

    pub fn open_in_memory() -> CoreResult<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> CoreResult<Self> {
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS categories (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                parent_id TEXT,
                icon TEXT NOT NULL,
                default_save_dir TEXT NOT NULL,
                auto_ext_rules TEXT NOT NULL DEFAULT '',
                sort_order INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                final_url TEXT,
                file_name TEXT NOT NULL,
                save_dir TEXT NOT NULL,
                category_id TEXT NOT NULL,
                total_size INTEGER,
                downloaded_size INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                accept_ranges INTEGER NOT NULL DEFAULT 0,
                max_threads INTEGER NOT NULL DEFAULT 8,
                etag TEXT,
                last_modified TEXT,
                headers_json TEXT NOT NULL DEFAULT '{}',
                speed_limit_bps INTEGER,
                checksum_algo TEXT,
                checksum_value TEXT,
                error_message TEXT,
                created_at INTEGER NOT NULL,
                completed_at INTEGER,
                protocol TEXT NOT NULL DEFAULT 'Http',
                mirrors_json TEXT NOT NULL DEFAULT '[]',
                bt_info_hash TEXT,
                uploaded_size INTEGER NOT NULL DEFAULT 0,
                elapsed_ms INTEGER NOT NULL DEFAULT 0,
                bt_only_files_json TEXT,
                auto_threads INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
            CREATE INDEX IF NOT EXISTS idx_tasks_category ON tasks(category_id);

            CREATE TABLE IF NOT EXISTS task_segments (
                task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
                seg_index INTEGER NOT NULL,
                start_byte INTEGER NOT NULL,
                current_byte INTEGER NOT NULL,
                end_byte INTEGER NOT NULL,
                status TEXT NOT NULL,
                PRIMARY KEY (task_id, seg_index)
            );

            CREATE TABLE IF NOT EXISTS app_settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL
            );
            ",
        )?;

        Self::migrate_tasks_columns(&conn)?;

        let storage = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        storage.seed_default_categories()?;
        storage.recover_interrupted_tasks()?;
        Ok(storage)
    }

    /// 无损增量迁移旧版 tasks 表，确保升级后原有下载记录与断点 100% 保留
    fn migrate_tasks_columns(conn: &Connection) -> CoreResult<()> {
        let mut existing = std::collections::HashSet::new();
        {
            let mut stmt = conn.prepare("PRAGMA table_info(tasks)")?;
            let cols = stmt.query_map([], |row| row.get::<_, String>(1))?;
            for c in cols {
                existing.insert(c?);
            }
        }

        let additions = [
            ("protocol", "ALTER TABLE tasks ADD COLUMN protocol TEXT NOT NULL DEFAULT 'Http'"),
            ("mirrors_json", "ALTER TABLE tasks ADD COLUMN mirrors_json TEXT NOT NULL DEFAULT '[]'"),
            ("bt_info_hash", "ALTER TABLE tasks ADD COLUMN bt_info_hash TEXT"),
            ("uploaded_size", "ALTER TABLE tasks ADD COLUMN uploaded_size INTEGER NOT NULL DEFAULT 0"),
            ("elapsed_ms", "ALTER TABLE tasks ADD COLUMN elapsed_ms INTEGER NOT NULL DEFAULT 0"),
            ("bt_only_files_json", "ALTER TABLE tasks ADD COLUMN bt_only_files_json TEXT"),
            ("auto_threads", "ALTER TABLE tasks ADD COLUMN auto_threads INTEGER NOT NULL DEFAULT 0"),
        ];

        for (col, ddl) in additions {
            if !existing.contains(col) {
                conn.execute(ddl, [])?;
            }
        }
        Ok(())
    }

    fn seed_default_categories(&self) -> CoreResult<()> {
        let base_dir = dirs::download_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("Neojet");

        let defaults = [
            (
                "software",
                "软件",
                "package",
                base_dir.join("Software"),
                "exe,msi,zip,7z,rar,tar,gz,dmg,deb,rpm",
                10,
            ),
            (
                "video",
                "视频",
                "video",
                base_dir.join("Video"),
                "mp4,mkv,avi,mov,wmv,flv,webm,ts",
                20,
            ),
            (
                "music",
                "音乐",
                "music",
                base_dir.join("Music"),
                "mp3,flac,wav,aac,ogg,m4a",
                30,
            ),
            (
                "document",
                "文档",
                "file-text",
                base_dir.join("Documents"),
                "pdf,doc,docx,xls,xlsx,ppt,pptx,epub,txt,md",
                40,
            ),
            (
                "bt",
                "BT 种子",
                "globe",
                base_dir.join("Torrents"),
                "torrent",
                45,
            ),
            (
                "general",
                "其他",
                "folder",
                base_dir,
                "",
                50,
            ),
        ];

        let conn = self.conn.lock().expect("storage mutex poisoned");
        for (id, name, icon, dir, rules, order) in defaults {
            conn.execute(
                "INSERT OR IGNORE INTO categories (id, name, parent_id, icon, default_save_dir, auto_ext_rules, sort_order)
                 VALUES (?1, ?2, NULL, ?3, ?4, ?5, ?6)",
                params![
                    id,
                    name,
                    icon,
                    dir.to_string_lossy().as_ref(),
                    rules,
                    order
                ],
            )?;
        }
        Ok(())
    }

    /// 程序崩溃或上次未正常退出时，将遗留的 Downloading / Probing 任务安全回退为 Paused
    fn recover_interrupted_tasks(&self) -> CoreResult<()> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        conn.execute(
            "UPDATE tasks SET status = 'Paused' WHERE status IN ('Downloading', 'Probing', 'Verifying')",
            [],
        )?;
        conn.execute(
            "UPDATE task_segments SET status = 'Pending' WHERE status = 'Active'",
            [],
        )?;
        Ok(())
    }

    pub fn list_categories(&self) -> CoreResult<Vec<Category>> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, name, parent_id, icon, default_save_dir, auto_ext_rules, sort_order
             FROM categories ORDER BY sort_order ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let rules_str: String = row.get(5)?;
            let rules = if rules_str.trim().is_empty() {
                Vec::new()
            } else {
                rules_str
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            };
            Ok(Category {
                id: row.get(0)?,
                name: row.get(1)?,
                parent_id: row.get(2)?,
                icon: row.get(3)?,
                default_save_dir: PathBuf::from(row.get::<_, String>(4)?),
                auto_ext_rules: rules,
                sort_order: row.get(6)?,
            })
        })?;

        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    pub fn match_category_for_file(&self, file_name: &str) -> CoreResult<Category> {
        let categories = self.list_categories()?;
        if let Some(cat) = categories
            .iter()
            .find(|c| c.matches_file_name(file_name))
            .cloned()
        {
            return Ok(cat);
        }
        categories
            .into_iter()
            .find(|c| c.id == "general")
            .ok_or_else(|| CoreError::Internal("默认分类 'general' 缺失".into()))
    }

    pub fn upsert_task(&self, task: &DownloadTask) -> CoreResult<()> {
        let headers_json = serde_json::to_string(&task.headers)?;
        let mirrors_json = serde_json::to_string(&task.mirror_urls)?;
        let bt_only_files_json: Option<String> = match &task.bt_only_files {
            Some(v) => Some(serde_json::to_string(v)?),
            None => None,
        };
        let (checksum_algo, checksum_val) = match &task.expected_checksum {
            Some((algo, val)) => (Some(algo.as_str().to_string()), Some(val.clone())),
            None => (None, None),
        };

        let conn = self.conn.lock().expect("storage mutex poisoned");
        conn.execute(
            "INSERT INTO tasks (
                id, url, final_url, file_name, save_dir, category_id,
                total_size, downloaded_size, status, accept_ranges, max_threads,
                etag, last_modified, headers_json, speed_limit_bps,
                checksum_algo, checksum_value, error_message, created_at, completed_at,
                protocol, mirrors_json, bt_info_hash, uploaded_size, elapsed_ms, bt_only_files_json, auto_threads
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6,
                ?7, ?8, ?9, ?10, ?11,
                ?12, ?13, ?14, ?15,
                ?16, ?17, ?18, ?19, ?20,
                ?21, ?22, ?23, ?24, ?25, ?26, ?27
            )
            ON CONFLICT(id) DO UPDATE SET
                final_url = excluded.final_url,
                file_name = excluded.file_name,
                save_dir = excluded.save_dir,
                category_id = excluded.category_id,
                total_size = excluded.total_size,
                downloaded_size = excluded.downloaded_size,
                status = excluded.status,
                accept_ranges = excluded.accept_ranges,
                max_threads = excluded.max_threads,
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                headers_json = excluded.headers_json,
                speed_limit_bps = excluded.speed_limit_bps,
                checksum_algo = excluded.checksum_algo,
                checksum_value = excluded.checksum_value,
                error_message = excluded.error_message,
                completed_at = excluded.completed_at,
                protocol = excluded.protocol,
                mirrors_json = excluded.mirrors_json,
                bt_info_hash = excluded.bt_info_hash,
                uploaded_size = excluded.uploaded_size,
                elapsed_ms = excluded.elapsed_ms,
                bt_only_files_json = excluded.bt_only_files_json,
                auto_threads = excluded.auto_threads
            ",
            params![
                task.id.to_string(),
                task.url,
                task.final_url,
                task.file_name,
                task.save_dir.to_string_lossy().as_ref(),
                task.category_id,
                task.total_size.map(|v| v as i64),
                task.downloaded_size as i64,
                task.status.as_str(),
                i32::from(task.accept_ranges),
                i32::from(task.max_threads),
                task.etag,
                task.last_modified,
                headers_json,
                task.speed_limit_bps.map(|v| v as i64),
                checksum_algo,
                checksum_val,
                task.error_message,
                task.created_at,
                task.completed_at,
                task.protocol.as_str(),
                mirrors_json,
                task.bt_info_hash,
                task.uploaded_size as i64,
                task.elapsed_ms as i64,
                bt_only_files_json,
                i32::from(task.auto_threads),
            ],
        )?;
        Ok(())
    }

    pub fn save_segments(&self, task_id: TaskId, downloaded_size: u64, segments: &[Segment]) -> CoreResult<()> {
        let mut conn = self.conn.lock().expect("storage mutex poisoned");
        let tx = conn.transaction()?;
        let id_str = task_id.to_string();

        tx.execute(
            "UPDATE tasks SET downloaded_size = ?1 WHERE id = ?2",
            params![downloaded_size as i64, id_str],
        )?;

        tx.execute(
            "DELETE FROM task_segments WHERE task_id = ?1",
            params![id_str],
        )?;

        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO task_segments (task_id, seg_index, start_byte, current_byte, end_byte, status)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for seg in segments {
                stmt.execute(params![
                    id_str,
                    i32::from(seg.index),
                    seg.start_byte as i64,
                    seg.current_byte as i64,
                    seg.end_byte as i64,
                    seg.status.as_str(),
                ])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn load_segments(&self, task_id: TaskId) -> CoreResult<Vec<Segment>> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT seg_index, start_byte, current_byte, end_byte, status
             FROM task_segments WHERE task_id = ?1 ORDER BY seg_index ASC",
        )?;
        let rows = stmt.query_map(params![task_id.to_string()], |row| {
            Ok(Segment {
                index: row.get::<_, i32>(0)? as u16,
                start_byte: row.get::<_, i64>(1)? as u64,
                current_byte: row.get::<_, i64>(2)? as u64,
                end_byte: row.get::<_, i64>(3)? as u64,
                status: SegmentStatus::from_str(&row.get::<_, String>(4)?),
            })
        })?;

        let mut segs = Vec::new();
        for r in rows {
            segs.push(r?);
        }
        Ok(segs)
    }

    pub fn list_tasks(&self) -> CoreResult<Vec<DownloadTask>> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, url, final_url, file_name, save_dir, category_id,
                    total_size, downloaded_size, status, accept_ranges, max_threads,
                    etag, last_modified, headers_json, speed_limit_bps,
                    checksum_algo, checksum_value, error_message, created_at, completed_at,
                    protocol, mirrors_json, bt_info_hash, uploaded_size, elapsed_ms, bt_only_files_json, auto_threads
             FROM tasks ORDER BY created_at DESC",
        )?;

        let rows = stmt.query_map([], Self::row_to_task)?;
        let mut tasks = Vec::new();
        for r in rows {
            tasks.push(r?);
        }
        Ok(tasks)
    }

    pub fn get_task(&self, id: TaskId) -> CoreResult<Option<DownloadTask>> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, url, final_url, file_name, save_dir, category_id,
                    total_size, downloaded_size, status, accept_ranges, max_threads,
                    etag, last_modified, headers_json, speed_limit_bps,
                    checksum_algo, checksum_value, error_message, created_at, completed_at,
                    protocol, mirrors_json, bt_info_hash, uploaded_size, elapsed_ms, bt_only_files_json, auto_threads
             FROM tasks WHERE id = ?1",
        )?;

        let mut rows = stmt.query(params![id.to_string()])?;
        if let Some(row) = rows.next()? {
            Ok(Some(Self::row_to_task(row)?))
        } else {
            Ok(None)
        }
    }

    pub fn delete_task(&self, id: TaskId) -> CoreResult<()> {
        let mut conn = self.conn.lock().expect("storage mutex poisoned");
        let tx = conn.transaction()?;
        let id_str = id.to_string();
        tx.execute(
            "DELETE FROM task_segments WHERE task_id = ?1",
            params![id_str],
        )?;
        tx.execute("DELETE FROM tasks WHERE id = ?1", params![id_str])?;
        tx.commit()?;
        Ok(())
    }

    pub fn load_preferences(&self) -> CoreResult<AppPreferences> {
        let conn = self.conn.lock().expect("storage mutex poisoned");
        let mut stmt =
            conn.prepare("SELECT value_json FROM app_settings WHERE key = 'preferences'")?;
        let mut rows = stmt.query([])?;
        if let Some(row) = rows.next()? {
            let json_str: String = row.get(0)?;
            if let Ok(prefs) = serde_json::from_str::<AppPreferences>(&json_str) {
                return Ok(prefs);
            }
        }
        Ok(AppPreferences::default())
    }

    pub fn save_preferences(&self, prefs: &AppPreferences) -> CoreResult<()> {
        let json_str = serde_json::to_string(prefs)?;
        let conn = self.conn.lock().expect("storage mutex poisoned");
        conn.execute(
            "INSERT INTO app_settings (key, value_json) VALUES ('preferences', ?1)
             ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            params![json_str],
        )?;
        Ok(())
    }

    fn row_to_task(row: &rusqlite::Row<'_>) -> rusqlite::Result<DownloadTask> {
        let id_str: String = row.get(0)?;
        let id = Uuid::parse_str(&id_str).unwrap_or_else(|_| Uuid::nil());
        let headers_json: String = row.get(13)?;
        let headers: RequestHeaders = serde_json::from_str(&headers_json).unwrap_or_default();

        let algo_opt: Option<String> = row.get(15)?;
        let val_opt: Option<String> = row.get(16)?;
        let expected_checksum = match (algo_opt.and_then(|a| ChecksumAlgo::from_str(&a)), val_opt) {
            (Some(algo), Some(val)) => Some((algo, val)),
            _ => None,
        };

        Ok(DownloadTask {
            id,
            url: row.get(1)?,
            final_url: row.get(2)?,
            file_name: row.get(3)?,
            save_dir: PathBuf::from(row.get::<_, String>(4)?),
            category_id: row.get(5)?,
            total_size: row.get::<_, Option<i64>>(6)?.map(|v| v as u64),
            downloaded_size: row.get::<_, i64>(7)? as u64,
            status: TaskStatus::from_str(&row.get::<_, String>(8)?),
            accept_ranges: row.get::<_, i32>(9)? != 0,
            max_threads: row.get::<_, i32>(10)? as u8,
            etag: row.get(11)?,
            last_modified: row.get(12)?,
            headers,
            speed_limit_bps: row.get::<_, Option<i64>>(14)?.map(|v| v as u64),
            expected_checksum,
            error_message: row.get(17)?,
            created_at: row.get(18)?,
            completed_at: row.get(19)?,
            protocol: ProtocolKind::from_str(&row.get::<_, String>(20)?),
            mirror_urls: serde_json::from_str(&row.get::<_, String>(21)?).unwrap_or_default(),
            bt_info_hash: row.get(22)?,
            uploaded_size: row.get::<_, i64>(23).unwrap_or(0).max(0) as u64,
            elapsed_ms: row.get::<_, i64>(24).unwrap_or(0).max(0) as u64,
            bt_only_files: row
                .get::<_, Option<String>>(25)?
                .and_then(|s| serde_json::from_str::<Vec<usize>>(&s).ok()),
            auto_threads: row.get::<_, i32>(26).unwrap_or(0) != 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_legacy_sqlite_schema_migration() {
        let tmp = tempfile::NamedTempFile::new().expect("temp db");
        {
            let conn = Connection::open(tmp.path()).expect("open legacy db");
            conn.execute_batch(
                "
                CREATE TABLE tasks (
                    id TEXT PRIMARY KEY,
                    url TEXT NOT NULL,
                    final_url TEXT,
                    file_name TEXT NOT NULL,
                    save_dir TEXT NOT NULL,
                    category_id TEXT NOT NULL,
                    total_size INTEGER,
                    downloaded_size INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    accept_ranges INTEGER NOT NULL DEFAULT 0,
                    max_threads INTEGER NOT NULL DEFAULT 8,
                    etag TEXT,
                    last_modified TEXT,
                    headers_json TEXT NOT NULL DEFAULT '{}',
                    speed_limit_bps INTEGER,
                    checksum_algo TEXT,
                    checksum_value TEXT,
                    error_message TEXT,
                    created_at INTEGER NOT NULL,
                    completed_at INTEGER
                );
                INSERT INTO tasks (id, url, file_name, save_dir, category_id, downloaded_size, status, created_at)
                VALUES ('00000000-0000-0000-0000-000000000001', 'https://example.com/old.zip', 'old.zip', './dl', 'software', 1024, 'Completed', 1700000000);
                ",
            )
            .expect("seed legacy row");
        }

        let storage = Storage::open(tmp.path()).expect("migrate legacy db");
        let tasks = storage.list_tasks().expect("list migrated tasks");
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].file_name, "old.zip");
        assert_eq!(tasks[0].protocol, ProtocolKind::Http);
        assert!(tasks[0].mirror_urls.is_empty());
        assert_eq!(tasks[0].elapsed_ms, 0);
        assert_eq!(tasks[0].bt_only_files, None);
        assert!(!tasks[0].auto_threads);

        let mut updated = tasks[0].clone();
        updated.bt_only_files = Some(vec![0, 2]);
        updated.auto_threads = true;
        storage.upsert_task(&updated).expect("upsert bt_only_files");
        let reloaded = storage
            .get_task(updated.id)
            .expect("get task")
            .expect("task exists");
        assert_eq!(reloaded.bt_only_files, Some(vec![0, 2]));
        assert!(reloaded.auto_threads);
    }
}
