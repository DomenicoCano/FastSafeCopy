use crate::engine::classifier::CategoryFilter;
use crate::types::{ConflictPolicy, IntegrityProfile, TransferOp};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum JournalJobStatus {
    Running,
    Paused,
    Interrupted,
    Completed,
    CompletedWithErrors,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalManifest {
    pub job_id: String,
    pub title: String,
    pub op: TransferOp,
    pub sources: Vec<PathBuf>,
    pub dest_dir: PathBuf,
    pub profile: IntegrityProfile,
    pub conflict_policy: ConflictPolicy,
    pub created_unix_ms: u64,
    pub status: JournalJobStatus,
    #[serde(default)]
    pub category_filter: CategoryFilter,
    #[serde(default)]
    pub auto_split_categories: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommittedEntry {
    pub rel_path: String,
    pub size: u64,
    pub blake3_hex: String,
}

pub struct JobJournal {
    manifest_path: PathBuf,
    committed_path: PathBuf,
    writer: Mutex<Option<File>>,
}

pub fn app_data_root() -> PathBuf {
    if let Ok(override_dir) = std::env::var("FASTSAFECOPY_DATA_DIR") {
        if !override_dir.trim().is_empty() {
            return PathBuf::from(override_dir);
        }
    }
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        return PathBuf::from(local).join("FastSafeCopy");
    }
    std::env::temp_dir().join("FastSafeCopy")
}

pub fn jobs_dir() -> PathBuf {
    app_data_root().join("jobs")
}

pub fn jobs_dir_in(base: &Path) -> PathBuf {
    base.join("jobs")
}

impl JobJournal {
    pub fn open_or_create(base_dir: &Path, manifest: &JournalManifest) -> Result<Self> {
        let dir = jobs_dir_in(base_dir);
        fs::create_dir_all(&dir)?;
        let manifest_path = dir.join(format!("{}.json", manifest.job_id));
        let committed_path = dir.join(format!("{}.committed.jsonl", manifest.job_id));

        let json = serde_json::to_string_pretty(manifest)?;
        fs::write(&manifest_path, json)?;

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&committed_path)?;

        Ok(Self {
            manifest_path,
            committed_path,
            writer: Mutex::new(Some(file)),
        })
    }

    pub fn load_committed_map(&self) -> HashSet<String> {
        let mut set = HashSet::new();
        if let Ok(f) = File::open(&self.committed_path) {
            let reader = BufReader::new(f);
            for line in reader.lines().map_while(Result::ok) {
                if let Ok(entry) = serde_json::from_str::<CommittedEntry>(&line) {
                    set.insert(entry.rel_path);
                }
            }
        }
        set
    }

    pub fn load_committed_entries(&self) -> Vec<CommittedEntry> {
        let mut list = Vec::new();
        if let Ok(f) = File::open(&self.committed_path) {
            let reader = BufReader::new(f);
            for line in reader.lines().map_while(Result::ok) {
                if let Ok(entry) = serde_json::from_str::<CommittedEntry>(&line) {
                    list.push(entry);
                }
            }
        }
        list
    }

    pub fn record_committed(&self, rel_path: &str, size: u64, blake3_hex: &str) -> Result<()> {
        let entry = CommittedEntry {
            rel_path: rel_path.to_string(),
            size,
            blake3_hex: blake3_hex.to_string(),
        };
        let line = serde_json::to_string(&entry)?;
        let mut guard = self.writer.lock().unwrap();
        if let Some(ref mut f) = *guard {
            writeln!(f, "{line}")?;
            f.flush()?;
        }
        Ok(())
    }

    pub fn set_status(&self, status: JournalJobStatus) -> Result<()> {
        if let Ok(data) = fs::read_to_string(&self.manifest_path) {
            if let Ok(mut m) = serde_json::from_str::<JournalManifest>(&data) {
                m.status = status;
                let json = serde_json::to_string_pretty(&m)?;
                fs::write(&self.manifest_path, json)?;
            }
        }
        Ok(())
    }
}

pub fn list_resumable_manifests(base_dir: &Path) -> Vec<JournalManifest> {
    let dir = jobs_dir_in(base_dir);
    let Ok(entries) = fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("json") {
            if let Ok(raw) = fs::read_to_string(&path) {
                if let Ok(mut m) = serde_json::from_str::<JournalManifest>(&raw) {
                    if matches!(
                        m.status,
                        JournalJobStatus::Running
                            | JournalJobStatus::Paused
                            | JournalJobStatus::Interrupted
                    ) {
                        m.status = JournalJobStatus::Interrupted;
                        out.push(m);
                    }
                }
            }
        }
    }
    out.sort_by(|a, b| b.created_unix_ms.cmp(&a.created_unix_ms));
    out
}

pub fn dismiss_journal_job(base_dir: &Path, job_id: &str) {
    let dir = jobs_dir_in(base_dir);
    let _ = fs::remove_file(dir.join(format!("{job_id}.json")));
    let _ = fs::remove_file(dir.join(format!("{job_id}.committed.jsonl")));
}
