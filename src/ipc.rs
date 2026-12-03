use crate::engine::classifier::CategoryFilter;
use crate::engine::journal::app_data_root;
use crate::types::{ConflictPolicy, IntegrityProfile, JobRequest, TransferEndpoint, TransferOp};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StagedData {
    updated_ms: u64,
    paths: Vec<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IpcCommand {
    Enqueue {
        op: TransferOp,
        sources: Vec<PathBuf>,
        dest_dir: PathBuf,
    },
    FocusAndPreselect {
        sources: Vec<PathBuf>,
    },
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn stage_file_path() -> PathBuf {
    app_data_root().join("staged.json")
}

fn stage_lock_path() -> PathBuf {
    app_data_root().join("stage.lock")
}

fn ipc_port_path() -> PathBuf {
    app_data_root().join("ipc_port.txt")
}

struct LockGuard(PathBuf);
impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn acquire_stage_lock() -> Option<LockGuard> {
    let lock = stage_lock_path();
    if let Some(p) = lock.parent() {
        let _ = fs::create_dir_all(p);
    }
    for _ in 0..30 {
        if OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock)
            .is_ok()
        {
            return Some(LockGuard(lock));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    None
}

/// Append a path to staged selection if called within 2.5s (multi-select in Explorer),
/// otherwise start a fresh staged list.
pub fn stage_path(path: PathBuf) -> Result<Vec<PathBuf>> {
    let _guard = acquire_stage_lock();
    let fpath = stage_file_path();
    if let Some(p) = fpath.parent() {
        fs::create_dir_all(p)?;
    }

    let now = now_ms();
    let mut paths = Vec::new();
    if let Ok(raw) = fs::read_to_string(&fpath) {
        if let Ok(prev) = serde_json::from_str::<StagedData>(&raw) {
            if now.saturating_sub(prev.updated_ms) <= 2500 {
                paths = prev.paths;
            }
        }
    }
    if !paths.contains(&path) {
        paths.push(path);
    }
    let data = StagedData {
        updated_ms: now,
        paths: paths.clone(),
    };
    fs::write(&fpath, serde_json::to_string_pretty(&data)?)?;
    Ok(paths)
}

pub fn load_staged_paths() -> Vec<PathBuf> {
    let fpath = stage_file_path();
    if let Ok(raw) = fs::read_to_string(fpath) {
        if let Ok(data) = serde_json::from_str::<StagedData>(&raw) {
            return data.paths;
        }
    }
    Vec::new()
}

pub fn try_send_ipc(cmd: &IpcCommand) -> bool {
    let Ok(port_str) = fs::read_to_string(ipc_port_path()) else {
        return false;
    };
    let Ok(port) = port_str.trim().parse::<u16>() else {
        return false;
    };
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let Ok(json) = serde_json::to_string(cmd) else {
        return false;
    };
    stream.write_all(json.as_bytes()).is_ok()
}

pub fn start_ipc_listener<F>(on_cmd: F)
where
    F: Fn(IpcCommand) + Send + 'static,
{
    std::thread::spawn(move || {
        let Ok(listener) = TcpListener::bind(("127.0.0.1", 0)) else {
            return;
        };
        let Ok(addr) = listener.local_addr() else {
            return;
        };
        let port_path = ipc_port_path();
        if let Some(p) = port_path.parent() {
            let _ = fs::create_dir_all(p);
        }
        let _ = fs::write(&port_path, addr.port().to_string());

        for stream in listener.incoming().flatten() {
            let mut s = stream;
            let mut buf = String::new();
            if s.read_to_string(&mut buf).is_ok() {
                if let Ok(cmd) = serde_json::from_str::<IpcCommand>(&buf) {
                    on_cmd(cmd);
                }
            }
        }
    });
}

pub fn build_job_from_ipc(
    op: TransferOp,
    sources: Vec<PathBuf>,
    dest_dir: PathBuf,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
) -> JobRequest {
    let count = sources.len();
    let first_name = sources
        .first()
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "файлы".to_string());
    let title = if count <= 1 {
        format!("{} ({first_name})", op.label_ru())
    } else {
        format!("{} ({first_name} и ещё {})", op.label_ru(), count - 1)
    };
    JobRequest {
        id: format!("job_{}", now_ms()),
        title,
        op,
        source: TransferEndpoint::LocalPaths(sources),
        destination: TransferEndpoint::LocalDir(dest_dir),
        profile,
        conflict_policy,
        resume_from_journal: true,
        category_filter: CategoryFilter::All,
        auto_split_categories: false,
    }
}
