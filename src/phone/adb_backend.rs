use crate::engine::classifier::{classify_path, resolve_split_rel_path, CategoryFilter};
use crate::engine::disk_transfer::TransferRuntimeHooks;
use crate::engine::integrity::{
    compute_file_blake3_with_cancel, compute_file_sha256_hex, create_preallocated_part,
    flush_and_close, part_path_for, verify_and_commit_part,
};
use crate::phone::PhoneEntry;
use crate::types::{
    wait_if_paused, ConflictPolicy, IntegrityProfile, JobPhase, SharedCounters, TransferOp,
};
use anyhow::{anyhow, bail, Context, Result};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufReader, Read, Write};
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use tar::Archive;

const CREATE_NO_WINDOW: u32 = 0x0800_0000;
const SMALL_ADB_THRESHOLD: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct AdbDeviceInfo {
    pub serial: String,
    pub model: String,
    pub authorized: bool,
}

#[derive(Debug, Clone)]
struct RemoteFile {
    remote_path: String,
    rel_path: String,
    size: u64,
}

pub fn find_adb_exe() -> Option<PathBuf> {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let local_adb = dir.join("adb.exe");
            if local_adb.is_file() {
                return Some(local_adb);
            }
        }
    }
    if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
        let sdk_adb = PathBuf::from(local_app)
            .join("Android")
            .join("Sdk")
            .join("platform-tools")
            .join("adb.exe");
        if sdk_adb.is_file() {
            return Some(sdk_adb);
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join("adb.exe");
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

fn adb_cmd(adb: &Path) -> Command {
    let mut cmd = Command::new(adb);
    cmd.creation_flags(CREATE_NO_WINDOW);
    cmd
}

fn shell_escape_posix(s: &str) -> String {
    let mut out = String::from("'");
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

pub fn list_adb_devices() -> Vec<AdbDeviceInfo> {
    let Some(adb) = find_adb_exe() else {
        return Vec::new();
    };
    let Ok(out) = adb_cmd(&adb).args(["devices", "-l"]).output() else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut devices = Vec::new();
    for line in text.lines().skip(1) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(serial) = parts.next() else {
            continue;
        };
        let Some(state) = parts.next() else {
            continue;
        };
        if state != "device" && state != "unauthorized" {
            continue;
        }
        let mut model = serial.to_string();
        for tok in parts {
            if let Some(m) = tok.strip_prefix("model:") {
                model = m.replace('_', " ");
                break;
            }
        }
        devices.push(AdbDeviceInfo {
            serial: serial.to_string(),
            model,
            authorized: state == "device",
        });
    }
    devices
}

pub fn list_dir(serial: &str, remote_dir: &str) -> Result<Vec<PhoneEntry>> {
    let adb = find_adb_exe().ok_or_else(|| anyhow!("adb.exe не найден"))?;
    let clean_dir = if remote_dir.trim().is_empty() {
        "/sdcard"
    } else {
        remote_dir.trim_end_matches('/')
    };
    let clean_dir = if clean_dir.is_empty() { "/" } else { clean_dir };

    // Use Toybox `ls -la` with full date format (`--full-time` fallback to plain `ls -la`)
    let script = format!(
        "cd {} && ls -la",
        shell_escape_posix(clean_dir)
    );
    let out = adb_cmd(&adb)
        .args(["-s", serial, "shell", &script])
        .output()
        .context("Не удалось выполнить команду ADB shell")?;

    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        bail!("Ошибка чтения каталога ADB ({clean_dir}): {err}");
    }

    let text = String::from_utf8_lossy(&out.stdout);
    let mut entries = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("total ") {
            continue;
        }
        // Format: drwxrwx--x 2 u0_a123 media_rw 4096 2026-11-20 14:22 DCIM
        // Or symlink: lrwxrwxrwx ... sdcard -> /storage/self/primary
        let mut tokens = Vec::new();
        let mut rest_idx = 0usize;
        let bytes = trimmed.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() && tokens.len() < 7 {
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if start < i {
                tokens.push(&trimmed[start..i]);
                rest_idx = i;
            }
        }
        if tokens.len() < 7 {
            continue;
        }
        let perms = tokens[0];
        let is_dir = perms.starts_with('d') || perms.starts_with('l');
        let size = tokens[4].parse::<u64>().unwrap_or(0);
        let modified = format!("{} {}", tokens[5], tokens[6]);
        let mut name = trimmed[rest_idx..].trim_start().to_string();
        if perms.starts_with('l') {
            if let Some((left, _)) = name.split_once(" -> ") {
                name = left.to_string();
            }
        }
        if name == "." || name == ".." || name.is_empty() {
            continue;
        }
        let full_path = if clean_dir == "/" {
            format!("/{name}")
        } else {
            format!("{clean_dir}/{name}")
        };
        entries.push(PhoneEntry {
            name,
            path_or_id: full_path,
            is_dir,
            size,
            modified,
        });
    }

    entries.sort_by(|a, b| {
        b.is_dir
            .cmp(&a.is_dir)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });
    Ok(entries)
}

fn enumerate_adb_files(adb: &Path, serial: &str, roots: &[String]) -> Result<Vec<RemoteFile>> {
    let mut files = Vec::new();
    for root in roots {
        let escaped = shell_escape_posix(root);
        // Check if file or dir, then use find + stat
        let cmd_str = format!(
            "if [ -f {escaped} ]; then stat -c '%s|%n' {escaped}; elif [ -d {escaped} ]; then find {escaped} -type f -exec stat -c '%s|%n' {{}} +; fi"
        );
        let out = adb_cmd(adb)
            .args(["-s", serial, "shell", &cmd_str])
            .output()?;
        if !out.status.success() {
            bail!(
                "Не удалось получить список файлов на Android ({root}): {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let base_parent = Path::new(root)
            .parent()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .unwrap_or_default();

        let text = String::from_utf8_lossy(&out.stdout);
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Some((size_str, rpath)) = line.split_once('|') {
                let size = size_str.trim().parse::<u64>().unwrap_or(0);
                let rpath = rpath.trim().to_string();
                let rel = if !base_parent.is_empty() && base_parent != "/" {
                    rpath
                        .strip_prefix(&(base_parent.clone() + "/"))
                        .unwrap_or_else(|| rpath.trim_start_matches('/'))
                        .to_string()
                } else {
                    rpath.trim_start_matches('/').to_string()
                };
                files.push(RemoteFile {
                    remote_path: rpath,
                    rel_path: rel,
                    size,
                });
            }
        }
    }
    Ok(files)
}

fn remote_sha256_batch(adb: &Path, serial: &str, remote_paths: &[&str]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for chunk in remote_paths.chunks(32) {
        let args: String = chunk
            .iter()
            .map(|p| shell_escape_posix(p))
            .collect::<Vec<_>>()
            .join(" ");
        let script = format!("sha256sum {args}");
        if let Ok(out) = adb_cmd(adb)
            .args(["-s", serial, "shell", &script])
            .output()
        {
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout);
                for line in text.lines() {
                    let trimmed = line.trim();
                    if trimmed.len() > 66 {
                        let hash = &trimmed[..64];
                        let path = trimmed[64..].trim_start();
                        if hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                            map.insert(path.to_string(), hash.to_ascii_lowercase());
                        }
                    }
                }
            }
        }
    }
    map
}

fn delete_remote_file(adb: &Path, serial: &str, remote_path: &str) -> Result<()> {
    let script = format!("rm -f {}", shell_escape_posix(remote_path));
    let out = adb_cmd(adb)
        .args(["-s", serial, "shell", &script])
        .output()?;
    if !out.status.success() {
        bail!(
            "Не удалось удалить файл на смартфоне {}: {}",
            remote_path,
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}

pub fn pick_existing_adb_dir(serial: &str, candidates: &[&str]) -> String {
    if let Some(adb) = find_adb_exe() {
        for cand in candidates {
            let script = format!("if [ -d {} ]; then echo OK; fi", shell_escape_posix(cand));
            if let Ok(out) = adb_cmd(&adb).args(["-s", serial, "shell", &script]).output() {
                if String::from_utf8_lossy(&out.stdout).contains("OK") {
                    return (*cand).to_string();
                }
            }
        }
    }
    candidates.last().copied().unwrap_or("/sdcard").to_string()
}

pub fn transfer_adb_to_pc(
    serial: &str,
    remote_roots: &[String],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    transfer_adb_to_pc_filtered(
        serial,
        remote_roots,
        dest_dir,
        op,
        profile,
        conflict_policy,
        CategoryFilter::All,
        false,
        counters,
        hooks,
    )
}

pub fn transfer_adb_to_pc_filtered(
    serial: &str,
    remote_roots: &[String],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    category_filter: CategoryFilter,
    auto_split_categories: bool,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let adb = find_adb_exe().ok_or_else(|| anyhow!("adb.exe не найден"))?;
    (hooks.on_phase)(JobPhase::Preparing);
    if !dest_dir.exists() {
        fs::create_dir_all(dest_dir)?;
    }

    let raw_files = enumerate_adb_files(&adb, serial, remote_roots)?;
    let mut remote_files = Vec::new();
    let mut claimed_split = HashSet::new();
    for mut rf in raw_files {
        let fname = Path::new(&rf.remote_path)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| rf.rel_path.clone());
        let cat = classify_path(&rf.remote_path, &fname);
        if !category_filter.matches(cat) {
            continue;
        }
        if auto_split_categories {
            rf.rel_path = resolve_split_rel_path(cat, &fname, &mut claimed_split);
        }
        remote_files.push(rf);
    }

    let total_files = remote_files.len() as u64;
    let total_bytes: u64 = remote_files.iter().map(|f| f.size).sum();
    counters.total_files.store(total_files, Ordering::Relaxed);
    counters.total_bytes.store(total_bytes, Ordering::Relaxed);

    let mut small_files = Vec::new();
    let mut large_files = Vec::new();
    for rf in remote_files {
        if rf.size < SMALL_ADB_THRESHOLD {
            small_files.push(rf);
        } else {
            large_files.push(rf);
        }
    }

    (hooks.on_phase)(JobPhase::Transferring);
    let mut had_errors = false;

    // 1. Batch tar stream for small files if >= 4 items (dramatically faster over USB!)
    if small_files.len() >= 4 && !counters.cancelled.load(Ordering::Relaxed) {
        let mut fallback_items = Vec::new();
        for batch in small_files.chunks(64) {
            if !wait_if_paused(counters) {
                break;
            }
            if let Err(e) =
                pull_small_tar_batch(&adb, serial, batch, dest_dir, op, profile, conflict_policy, counters, hooks)
            {
                (hooks.on_error)(&format!("Переход на поштучную загрузку пакета ADB: {e:#}"));
                fallback_items.extend_from_slice(batch);
            }
        }
        for rf in fallback_items {
            if !wait_if_paused(counters) {
                break;
            }
            if let Err(e) = pull_single_adb_file(&adb, serial, &rf, dest_dir, op, profile, conflict_policy, counters, hooks) {
                had_errors = true;
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&format!("{}: {e:#}", rf.rel_path));
            }
        }
    } else {
        for rf in &small_files {
            if !wait_if_paused(counters) {
                break;
            }
            if let Err(e) = pull_single_adb_file(&adb, serial, rf, dest_dir, op, profile, conflict_policy, counters, hooks) {
                had_errors = true;
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&format!("{}: {e:#}", rf.rel_path));
            }
        }
    }

    // 2. Large files with live polling + remote SHA-256 verification
    for rf in &large_files {
        if !wait_if_paused(counters) {
            break;
        }
        if let Err(e) = pull_single_adb_file(&adb, serial, rf, dest_dir, op, profile, conflict_policy, counters, hooks) {
            had_errors = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            (hooks.on_error)(&format!("{}: {e:#}", rf.rel_path));
        }
        (hooks.on_phase)(JobPhase::Transferring);
    }

    if counters.cancelled.load(Ordering::Relaxed) {
        (hooks.on_phase)(JobPhase::Cancelled);
    } else if had_errors {
        (hooks.on_phase)(JobPhase::CompletedWithErrors);
    } else {
        (hooks.on_phase)(JobPhase::Completed);
    }
    Ok(())
}

fn resolve_pc_target(
    dest_dir: &Path,
    rel_path: &str,
    policy: ConflictPolicy,
) -> (PathBuf, bool) {
    let mut rel_clean = PathBuf::new();
    for comp in rel_path.split('/').filter(|s| !s.is_empty() && *s != "." && *s != "..") {
        rel_clean.push(comp);
    }
    let target = dest_dir.join(rel_clean);
    if !target.exists() {
        return (target, false);
    }
    match policy {
        ConflictPolicy::SafeOverwrite => (target, true),
        ConflictPolicy::AutoRename | ConflictPolicy::SkipIdentical => {
            let parent = target.parent().unwrap_or(dest_dir);
            let stem = target.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
            let ext = target.extension().and_then(|e| e.to_str());
            for i in 1..10_000 {
                let name = match ext {
                    Some(e) if !e.is_empty() => format!("{stem} ({i}).{e}"),
                    _ => format!("{stem} ({i})"),
                };
                let cand = parent.join(name);
                if !cand.exists() {
                    return (cand, false);
                }
            }
            (target, false)
        }
    }
}

fn pull_small_tar_batch(
    adb: &Path,
    serial: &str,
    batch: &[RemoteFile],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let mut remote_hashes = HashMap::new();
    if !matches!(profile, IntegrityProfile::FastStream) {
        let refs: Vec<&str> = batch.iter().map(|f| f.remote_path.as_str()).collect();
        remote_hashes = remote_sha256_batch(adb, serial, &refs);
    }

    // Stream tar archive from root `/` with relative paths (without leading `/`)
    let mut tar_args = String::from("tar -cf - -C /");
    let mut by_tar_key: HashMap<String, (&RemoteFile, PathBuf, bool)> = HashMap::new();
    for rf in batch {
        let tar_key = rf.remote_path.trim_start_matches('/').to_string();
        let (target, overwrite) = resolve_pc_target(dest_dir, &rf.rel_path, conflict_policy);
        if let Some(p) = target.parent() {
            fs::create_dir_all(p)?;
        }
        tar_args.push(' ');
        tar_args.push_str(&shell_escape_posix(&tar_key));
        by_tar_key.insert(tar_key, (rf, target, overwrite));
    }

    let mut child = adb_cmd(adb)
        .args(["-s", serial, "exec-out", &tar_args])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("Не удалось запустить потоковый tar через ADB")?;

    let stdout = child.stdout.take().ok_or_else(|| anyhow!("Нет stdout у ADB"))?;
    let mut archive = Archive::new(BufReader::with_capacity(512 * 1024, stdout));

    let mut extracted_paths: HashSet<String> = HashSet::new();
    let mut buf = [0u8; 64 * 1024];

    for entry_res in archive.entries()? {
        if !wait_if_paused(counters) {
            let _ = child.kill();
            bail!("Отменено");
        }
        let mut entry = entry_res?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let entry_path = entry
            .path()?
            .to_string_lossy()
            .replace('\\', "/")
            .trim_start_matches("./")
            .trim_start_matches('/')
            .to_string();

        let Some((rf, target_dest, overwrite)) = by_tar_key.get(&entry_path) else {
            continue;
        };

        (hooks.on_current_file)(&rf.rel_path);
        let part_path = part_path_for(target_dest);
        let mut dst_file = create_preallocated_part(&part_path, rf.size)?;
        let mut b3 = blake3::Hasher::new();
        let mut written = 0u64;
        loop {
            let n = entry.read(&mut buf)?;
            if n == 0 {
                break;
            }
            b3.update(&buf[..n]);
            dst_file.write_all(&buf[..n])?;
            written += n as u64;
            counters.done_bytes.fetch_add(n as u64, Ordering::Relaxed);
        }
        flush_and_close(dst_file)?;

        if !matches!(profile, IntegrityProfile::FastStream) {
            if let Some(expected_sha) = remote_hashes.get(&rf.remote_path) {
                let (pc_sha, _) = compute_file_sha256_hex(&part_path)?;
                if &pc_sha != expected_sha {
                    let _ = fs::remove_file(&part_path);
                    bail!("SHA-256 не совпал с телефоном для {}", rf.remote_path);
                }
            }
        }

        verify_and_commit_part(
            &part_path,
            target_dest,
            written,
            Some(b3.finalize()),
            profile,
            None,
            *overwrite,
            Some(&counters.cancelled),
            None,
        )?;
        counters.done_files.fetch_add(1, Ordering::Relaxed);
        counters.verified_files.fetch_add(1, Ordering::Relaxed);
        extracted_paths.insert(entry_path);

        if op == TransferOp::Move {
            delete_remote_file(adb, serial, &rf.remote_path)?;
        }
    }

    let status = child.wait()?;
    if !status.success() || extracted_paths.len() != batch.len() {
        bail!(
            "Пакет tar завершился неполностью ({}/{} файлов)",
            extracted_paths.len(),
            batch.len()
        );
    }
    Ok(())
}

fn pull_single_adb_file(
    adb: &Path,
    serial: &str,
    rf: &RemoteFile,
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    (hooks.on_current_file)(&rf.rel_path);
    let (target_dest, overwrite) = resolve_pc_target(dest_dir, &rf.rel_path, conflict_policy);
    if let Some(p) = target_dest.parent() {
        fs::create_dir_all(p)?;
    }
    let part_path = part_path_for(&target_dest);
    let _ = fs::remove_file(&part_path);

    let mut child = adb_cmd(adb)
        .args([
            "-s",
            serial,
            "pull",
            &rf.remote_path,
            &part_path.to_string_lossy(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("Не удалось запустить adb pull")?;

    let mut reported_bytes = 0u64;
    loop {
        if counters.cancelled.load(Ordering::Relaxed) {
            let _ = child.kill();
            let _ = fs::remove_file(&part_path);
            bail!("Отменено");
        }
        if let Ok(meta) = fs::metadata(&part_path) {
            let cur = meta.len().min(rf.size);
            if cur > reported_bytes {
                counters
                    .done_bytes
                    .fetch_add(cur - reported_bytes, Ordering::Relaxed);
                reported_bytes = cur;
            }
        }
        match child.try_wait()? {
            Some(status) => {
                if !status.success() {
                    let _ = fs::remove_file(&part_path);
                    bail!("adb pull завершился с ошибкой ({status})");
                }
                break;
            }
            None => std::thread::sleep(std::time::Duration::from_millis(100)),
        }
    }

    let final_len = fs::metadata(&part_path)
        .with_context(|| format!("Не найден скачанный файл {}", part_path.display()))?
        .len();
    if final_len > reported_bytes {
        counters
            .done_bytes
            .fetch_add(final_len - reported_bytes, Ordering::Relaxed);
    }

    // Flush to physical disk
    let f = fs::OpenOptions::new().write(true).open(&part_path)?;
    flush_and_close(f)?;

    (hooks.on_phase)(JobPhase::Verifying);

    // Cross-verify SHA-256 against Android phone directly when Strict or Paranoid
    if !matches!(profile, IntegrityProfile::FastStream) {
        let remote_hashes = remote_sha256_batch(adb, serial, &[rf.remote_path.as_str()]);
        if let Some(expected_sha) = remote_hashes.get(&rf.remote_path) {
            let (pc_sha, _) = compute_file_sha256_hex(&part_path)?;
            if &pc_sha != expected_sha {
                let _ = fs::remove_file(&part_path);
                bail!(
                    "КРИТИЧЕСКАЯ ОШИБКА: SHA-256 на телефоне ({expected_sha}) != на ПК ({pc_sha})!"
                );
            }
        }
    }

    let (b3_hash, _) = compute_file_blake3_with_cancel(&part_path, Some(&counters.cancelled))?;
    verify_and_commit_part(
        &part_path,
        &target_dest,
        rf.size,
        Some(b3_hash),
        profile,
        None,
        overwrite,
        Some(&counters.cancelled),
        None,
    )?;

    counters.done_files.fetch_add(1, Ordering::Relaxed);
    counters.verified_files.fetch_add(1, Ordering::Relaxed);

    if op == TransferOp::Move {
        delete_remote_file(adb, serial, &rf.remote_path)?;
    }

    Ok(())
}

pub fn transfer_pc_to_adb(
    sources: &[PathBuf],
    serial: &str,
    remote_dest_dir: &str,
    op: TransferOp,
    profile: IntegrityProfile,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let adb = find_adb_exe().ok_or_else(|| anyhow!("adb.exe не найден"))?;
    (hooks.on_phase)(JobPhase::Preparing);

    let mut files = Vec::new();
    for src in sources {
        if src.is_file() {
            let meta = fs::metadata(src)?;
            let name = src
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            files.push((src.clone(), name, meta.len()));
        } else if src.is_dir() {
            let root_name = src
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            for entry in walkdir::WalkDir::new(src).into_iter().flatten() {
                if entry.file_type().is_file() {
                    let meta = entry.metadata()?;
                    let rel = entry.path().strip_prefix(src)?;
                    let rel_str = format!(
                        "{root_name}/{}",
                        rel.to_string_lossy().replace('\\', "/")
                    );
                    files.push((entry.path().to_path_buf(), rel_str, meta.len()));
                }
            }
        }
    }

    counters.total_files.store(files.len() as u64, Ordering::Relaxed);
    counters
        .total_bytes
        .store(files.iter().map(|f| f.2).sum(), Ordering::Relaxed);

    (hooks.on_phase)(JobPhase::Transferring);
    let base_remote = remote_dest_dir.trim_end_matches('/');
    let mut had_errors = false;

    for (src_path, rel_path, size) in &files {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(rel_path);
        let remote_final = format!("{base_remote}/{rel_path}");
        let remote_part = format!("{remote_final}.fscpart");
        if let Some((parent_dir, _)) = remote_final.rsplit_once('/') {
            let _ = adb_cmd(&adb)
                .args([
                    "-s",
                    serial,
                    "shell",
                    &format!("mkdir -p {}", shell_escape_posix(parent_dir)),
                ])
                .output();
        }

        let out = adb_cmd(&adb)
            .args([
                "-s",
                serial,
                "push",
                &src_path.to_string_lossy(),
                &remote_part,
            ])
            .output();

        let ok = match out {
            Ok(o) if o.status.success() => true,
            Ok(o) => {
                had_errors = true;
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&format!(
                    "{rel_path}: ошибка adb push: {}",
                    String::from_utf8_lossy(&o.stderr)
                ));
                false
            }
            Err(e) => {
                had_errors = true;
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&format!("{rel_path}: {e}"));
                false
            }
        };
        if !ok {
            continue;
        }

        if !matches!(profile, IntegrityProfile::FastStream) {
            (hooks.on_phase)(JobPhase::Verifying);
            let (pc_sha, _) = compute_file_sha256_hex(src_path)?;
            let remote_hashes = remote_sha256_batch(adb.as_path(), serial, &[remote_part.as_str()]);
            if let Some(phone_sha) = remote_hashes.get(&remote_part) {
                if phone_sha != &pc_sha {
                    let _ = delete_remote_file(&adb, serial, &remote_part);
                    had_errors = true;
                    counters.failed_files.fetch_add(1, Ordering::Relaxed);
                    (hooks.on_error)(&format!(
                        "{rel_path}: SHA-256 на телефоне не совпал с ПК"
                    ));
                    continue;
                }
            }
            (hooks.on_phase)(JobPhase::Transferring);
        }

        let mv_script = format!(
            "mv {} {}",
            shell_escape_posix(&remote_part),
            shell_escape_posix(&remote_final)
        );
        let mv_out = adb_cmd(&adb)
            .args(["-s", serial, "shell", &mv_script])
            .output()?;
        if !mv_out.status.success() {
            had_errors = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            (hooks.on_error)(&format!(
                "{rel_path}: не удалось переименовать .fscpart на телефоне"
            ));
            continue;
        }

        counters.done_bytes.fetch_add(*size, Ordering::Relaxed);
        counters.done_files.fetch_add(1, Ordering::Relaxed);
        counters.verified_files.fetch_add(1, Ordering::Relaxed);

        if op == TransferOp::Move {
            let _ = fs::remove_file(src_path);
        }
    }

    if counters.cancelled.load(Ordering::Relaxed) {
        (hooks.on_phase)(JobPhase::Cancelled);
    } else if had_errors {
        (hooks.on_phase)(JobPhase::CompletedWithErrors);
    } else {
        (hooks.on_phase)(JobPhase::Completed);
    }
    Ok(())
}
