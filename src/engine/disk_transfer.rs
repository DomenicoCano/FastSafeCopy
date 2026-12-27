use crate::engine::classifier::{classify_path, resolve_split_rel_path, CategoryFilter};
use crate::engine::hdd_rescue::{self, open_sequential_read, ReadFaultHook};
use crate::engine::integrity::{
    compute_file_blake3_with_cancel, create_preallocated_part, flush_and_close, part_path_for,
    verify_and_commit_part, FaultHook,
};
use crate::engine::journal::{app_data_root, JobJournal, JournalJobStatus, JournalManifest};
use crate::hardware::disk_probe::{extract_drive_letter, get_free_space_for_path, probe_path_hardware};
use crate::types::{
    format_bytes, wait_if_paused, ConflictPolicy, IntegrityProfile, JobPhase, SharedCounters,
    TransferOp,
};
use anyhow::{anyhow, bail, Context, Result};
use crossbeam_channel::bounded;
use rayon::prelude::*;
use std::collections::HashSet;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use walkdir::WalkDir;

const SMALL_FILE_THRESHOLD: u64 = 2 * 1024 * 1024;
const SMALL_BUF_SIZE: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct PlannedFile {
    pub src: PathBuf,
    pub dest: PathBuf,
    pub rel_key: String,
    pub size: u64,
    pub mtime: Option<SystemTime>,
}

pub struct TransferRuntimeHooks {
    pub on_phase: Box<dyn Fn(JobPhase) + Send + Sync>,
    pub on_current_file: Box<dyn Fn(&str) + Send + Sync>,
    pub on_error: Box<dyn Fn(&str) + Send + Sync>,
    pub fault_hook: Option<Arc<FaultHook>>,
    pub read_fault_hook: Option<Arc<ReadFaultHook>>,
    pub journal_base_dir: PathBuf,
}

impl Default for TransferRuntimeHooks {
    fn default() -> Self {
        Self {
            on_phase: Box::new(|_| {}),
            on_current_file: Box::new(|_| {}),
            on_error: Box::new(|_| {}),
            fault_hook: None,
            read_fault_hook: None,
            journal_base_dir: app_data_root(),
        }
    }
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn auto_rename_path(path: &Path) -> PathBuf {
    if !path.exists() {
        return path.to_path_buf();
    }
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = path.extension().and_then(|e| e.to_str());
    for idx in 1..10_000 {
        let candidate_name = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
            _ => format!("{stem} ({idx})"),
        };
        let candidate = parent.join(candidate_name);
        if !candidate.exists() {
            return candidate;
        }
    }
    path.to_path_buf()
}

/// Enumerate all files from `sources` into `dest_dir`, also returning directories to prune on Move.
pub fn plan_disk_transfer(
    sources: &[PathBuf],
    dest_dir: &Path,
) -> Result<(Vec<PlannedFile>, Vec<PathBuf>, Vec<PathBuf>)> {
    plan_disk_transfer_filtered(sources, dest_dir, CategoryFilter::All, false)
}

pub fn plan_disk_transfer_filtered(
    sources: &[PathBuf],
    dest_dir: &Path,
    category_filter: CategoryFilter,
    auto_split_categories: bool,
) -> Result<(Vec<PlannedFile>, Vec<PathBuf>, Vec<PathBuf>)> {
    let (files, dirs, cleanup, _) =
        plan_disk_transfer_resilient(sources, dest_dir, category_filter, auto_split_categories, false)?;
    Ok((files, dirs, cleanup))
}

pub fn plan_disk_transfer_resilient(
    sources: &[PathBuf],
    dest_dir: &Path,
    category_filter: CategoryFilter,
    auto_split_categories: bool,
    tolerate_entry_errors: bool,
) -> Result<(Vec<PlannedFile>, Vec<PathBuf>, Vec<PathBuf>, Vec<String>)> {
    let mut files = Vec::new();
    let mut dirs_to_create = HashSet::new();
    let mut source_dirs_for_cleanup = Vec::new();
    let mut claimed_split = HashSet::new();
    let mut scan_errors = Vec::new();

    for src_root in sources {
        if !src_root.exists() {
            bail!("Источник не найден: {}", src_root.display());
        }
        if src_root.is_file() {
            let meta = match fs::metadata(src_root) {
                Ok(m) => m,
                Err(e) if tolerate_entry_errors => {
                    scan_errors.push(format!("{}: {e}", src_root.display()));
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let name = src_root
                .file_name()
                .ok_or_else(|| anyhow!("Некорректное имя файла: {}", src_root.display()))?;
            let name_str = name.to_string_lossy().to_string();
            let cat = classify_path(&src_root.to_string_lossy(), &name_str);
            if !category_filter.matches(cat) {
                continue;
            }
            let (dest, rel_key) = if auto_split_categories {
                let rel_split = resolve_split_rel_path(cat, &name_str, &mut claimed_split);
                let dest = dest_dir.join(rel_split.replace('/', "\\"));
                if let Some(p) = dest.parent() {
                    dirs_to_create.insert(p.to_path_buf());
                }
                (dest, rel_split)
            } else {
                dirs_to_create.insert(dest_dir.to_path_buf());
                (dest_dir.join(name), name_str)
            };
            files.push(PlannedFile {
                src: src_root.clone(),
                dest,
                rel_key,
                size: meta.len(),
                mtime: meta.modified().ok(),
            });
        } else if src_root.is_dir() {
            let root_name = src_root
                .file_name()
                .ok_or_else(|| anyhow!("Некорректное имя папки: {}", src_root.display()))?;
            let target_base = dest_dir.join(root_name);
            if !auto_split_categories {
                dirs_to_create.insert(target_base.clone());
            }
            source_dirs_for_cleanup.push(src_root.clone());

            for entry_res in WalkDir::new(src_root).follow_links(false) {
                let entry = match entry_res {
                    Ok(e) => e,
                    Err(e) if tolerate_entry_errors => {
                        let where_str = e
                            .path()
                            .map(|p| p.display().to_string())
                            .unwrap_or_else(|| src_root.display().to_string());
                        scan_errors.push(format!("Ошибка чтения каталога {where_str}: {e}"));
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };
                let rel = match entry.path().strip_prefix(src_root) {
                    Ok(r) => r,
                    Err(e) if tolerate_entry_errors => {
                        scan_errors.push(format!("{}: {e}", entry.path().display()));
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };
                if entry.file_type().is_dir() {
                    if !auto_split_categories && matches!(category_filter, CategoryFilter::All) {
                        dirs_to_create.insert(target_base.join(rel));
                    }
                } else if entry.file_type().is_file() {
                    let meta = match entry.metadata() {
                        Ok(m) => m,
                        Err(e) if tolerate_entry_errors => {
                            scan_errors.push(format!("Ошибка метаданных {}: {e}", entry.path().display()));
                            continue;
                        }
                        Err(e) => return Err(e.into()),
                    };
                    let file_name = entry.file_name().to_string_lossy().to_string();
                    let cat = classify_path(&entry.path().to_string_lossy(), &file_name);
                    if !category_filter.matches(cat) {
                        continue;
                    }
                    let (target_path, rel_key) = if auto_split_categories {
                        let rel_split = resolve_split_rel_path(cat, &file_name, &mut claimed_split);
                        let dest = dest_dir.join(rel_split.replace('/', "\\"));
                        if let Some(parent) = dest.parent() {
                            dirs_to_create.insert(parent.to_path_buf());
                        }
                        (dest, rel_split)
                    } else {
                        let target_path = target_base.join(rel);
                        if let Some(parent) = target_path.parent() {
                            dirs_to_create.insert(parent.to_path_buf());
                        }
                        let rel_key = Path::new(root_name)
                            .join(rel)
                            .to_string_lossy()
                            .replace('\\', "/");
                        (target_path, rel_key)
                    };
                    files.push(PlannedFile {
                        src: entry.path().to_path_buf(),
                        dest: target_path,
                        rel_key,
                        size: meta.len(),
                        mtime: meta.modified().ok(),
                    });
                }
            }
        }
    }

    let mut sorted_dirs: Vec<PathBuf> = dirs_to_create.into_iter().collect();
    sorted_dirs.sort_by_key(|p| p.components().count());
    Ok((files, sorted_dirs, source_dirs_for_cleanup, scan_errors))
}

fn same_volume(a: &Path, b: &Path) -> bool {
    match (extract_drive_letter(a), extract_drive_letter(b)) {
        (Some(da), Some(db)) => da == db,
        _ => false,
    }
}

/// Execute a disk-to-disk Copy/Move job with two-lane parallelism, integrity verification,
/// journal persistence, and zero-corruption guarantees.
pub fn execute_disk_job(
    job_id: &str,
    title: &str,
    op: TransferOp,
    sources: &[PathBuf],
    dest_dir: &Path,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    resume_from_journal: bool,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    execute_disk_job_filtered(
        job_id,
        title,
        op,
        sources,
        dest_dir,
        profile,
        conflict_policy,
        resume_from_journal,
        CategoryFilter::All,
        false,
        counters,
        hooks,
    )
}

pub fn execute_disk_job_filtered(
    job_id: &str,
    title: &str,
    op: TransferOp,
    sources: &[PathBuf],
    dest_dir: &Path,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    resume_from_journal: bool,
    category_filter: CategoryFilter,
    auto_split_categories: bool,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    (hooks.on_phase)(JobPhase::Preparing);
    // In HDD Rescue mode, the aging source disk is strictly Read-Only.
    let effective_op = if profile == IntegrityProfile::HddRescueToSsd {
        TransferOp::Copy
    } else {
        op
    };
    if !dest_dir.exists() {
        fs::create_dir_all(dest_dir)
            .with_context(|| format!("Не удалось создать папку назначения {}", dest_dir.display()))?;
    }

    let manifest = JournalManifest {
        job_id: job_id.to_string(),
        title: title.to_string(),
        op: effective_op,
        sources: sources.to_vec(),
        dest_dir: dest_dir.to_path_buf(),
        profile,
        conflict_policy,
        created_unix_ms: now_unix_ms(),
        status: JournalJobStatus::Running,
        category_filter,
        auto_split_categories,
    };
    let journal = Arc::new(JobJournal::open_or_create(&hooks.journal_base_dir, &manifest)?);
    let committed_before = if resume_from_journal {
        journal.load_committed_map()
    } else {
        HashSet::new()
    };

    let (planned_files, dirs_to_create, source_dirs_for_cleanup, scan_errors) =
        plan_disk_transfer_resilient(
            sources,
            dest_dir,
            category_filter,
            auto_split_categories,
            true,
        )?;
    if !scan_errors.is_empty() {
        for err in &scan_errors {
            (hooks.on_error)(err);
        }
        counters
            .failed_files
            .fetch_add(scan_errors.len() as u64, Ordering::Relaxed);
    }

    let total_files = planned_files.len() as u64;
    let total_bytes: u64 = planned_files.iter().map(|f| f.size).sum();
    counters.total_files.store(total_files, Ordering::Relaxed);
    counters.total_bytes.store(total_bytes, Ordering::Relaxed);

    // Pre-create directory tree in one pass
    for d in &dirs_to_create {
        if !d.exists() {
            fs::create_dir_all(d)?;
        }
    }

    // Check free space on destination (excluding bytes already committed/same-volume move)
    let mut needed_bytes = 0u64;
    let mut remaining_files = Vec::new();
    for item in planned_files {
        if committed_before.contains(&item.rel_key) {
            if let Ok(meta) = fs::metadata(&item.dest) {
                if meta.len() == item.size {
                    counters.done_files.fetch_add(1, Ordering::Relaxed);
                    counters.skipped_files.fetch_add(1, Ordering::Relaxed);
                    counters.verified_files.fetch_add(1, Ordering::Relaxed);
                    counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
                    if effective_op == TransferOp::Move && item.src.exists() {
                        let _ = fs::remove_file(&item.src);
                    }
                    continue;
                }
            }
        }
        // Clean stale .fscpart if left by crash
        let stale_part = part_path_for(&item.dest);
        if stale_part.exists() {
            let _ = fs::remove_file(&stale_part);
        }
        if !(effective_op == TransferOp::Move && same_volume(&item.src, dest_dir)) {
            needed_bytes = needed_bytes.saturating_add(item.size);
        }
        remaining_files.push(item);
    }

    if let Some(free) = get_free_space_for_path(dest_dir) {
        if free < needed_bytes {
            let msg = format!(
                "Недостаточно места на диске {}: требуется {}, свободно {}",
                dest_dir.display(),
                format_bytes(needed_bytes),
                format_bytes(free)
            );
            let _ = journal.set_status(JournalJobStatus::CompletedWithErrors);
            bail!(msg);
        }
    }

    if profile == IntegrityProfile::HddRescueToSsd {
        hdd_rescue::execute_hdd_rescue_lane(
            dest_dir,
            remaining_files,
            conflict_policy,
            &scan_errors,
            counters,
            &journal,
            hooks,
        )?;
        if counters.cancelled.load(Ordering::Relaxed) {
            let _ = journal.set_status(JournalJobStatus::Cancelled);
            (hooks.on_phase)(JobPhase::Cancelled);
        } else if counters.failed_files.load(Ordering::Relaxed) > 0 {
            let _ = journal.set_status(JournalJobStatus::CompletedWithErrors);
            (hooks.on_phase)(JobPhase::CompletedWithErrors);
        } else {
            let _ = journal.set_status(JournalJobStatus::Completed);
            (hooks.on_phase)(JobPhase::Completed);
        }
        return Ok(());
    }

    let src_hw = sources
        .first()
        .map(|s| probe_path_hardware(s))
        .unwrap_or_else(|| probe_path_hardware(dest_dir));
    let dst_hw = probe_path_hardware(dest_dir);

    let small_threads = src_hw
        .small_file_threads()
        .min(dst_hw.small_file_threads())
        .max(1);
    let large_chunk = src_hw
        .large_chunk_bytes()
        .min(dst_hw.large_chunk_bytes())
        .max(2 * 1024 * 1024);

    let mut small_lane = Vec::new();
    let mut large_lane = Vec::new();
    for item in remaining_files {
        if item.size < SMALL_FILE_THRESHOLD {
            small_lane.push(item);
        } else {
            large_lane.push(item);
        }
    }

    (hooks.on_phase)(JobPhase::Transferring);
    let had_errors = Mutex::new(false);

    // 1. Small-file lane (multi-threaded pool on SSD, sequential on HDD)
    if !small_lane.is_empty() && !counters.cancelled.load(Ordering::Relaxed) {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(small_threads)
            .stack_size(4 * 1024 * 1024)
            .build()?;

        pool.install(|| {
            small_lane.par_iter().for_each(|item| {
                if !wait_if_paused(counters) {
                    return;
                }
                (hooks.on_current_file)(&item.rel_key);
                match transfer_single_small_file(
                    item,
                    op,
                    profile,
                    conflict_policy,
                    counters,
                    &journal,
                    hooks.fault_hook.as_deref(),
                ) {
                    Ok(()) => {}
                    Err(e) => {
                        *had_errors.lock().unwrap() = true;
                        counters.failed_files.fetch_add(1, Ordering::Relaxed);
                        (hooks.on_error)(&format!("{}: {e:#}", item.rel_key));
                    }
                }
            });
        });
    }

    // 2. Large-file lane (double-buffered streaming + preallocation + verify)
    for item in &large_lane {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(&item.rel_key);
        match transfer_single_large_file(
            item,
            op,
            profile,
            conflict_policy,
            large_chunk,
            counters,
            &journal,
            hooks,
        ) {
            Ok(()) => {}
            Err(e) => {
                *had_errors.lock().unwrap() = true;
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&format!("{}: {e:#}", item.rel_key));
            }
        }
        (hooks.on_phase)(JobPhase::Transferring);
    }

    if counters.cancelled.load(Ordering::Relaxed) {
        let _ = journal.set_status(JournalJobStatus::Cancelled);
        (hooks.on_phase)(JobPhase::Cancelled);
        return Ok(());
    }

    let any_errors = *had_errors.lock().unwrap() || !scan_errors.is_empty();
    if effective_op == TransferOp::Move && !any_errors {
        for dir in source_dirs_for_cleanup {
            remove_empty_dirs_bottom_up(&dir);
        }
    }

    if any_errors {
        let _ = journal.set_status(JournalJobStatus::CompletedWithErrors);
        (hooks.on_phase)(JobPhase::CompletedWithErrors);
    } else {
        let _ = journal.set_status(JournalJobStatus::Completed);
        (hooks.on_phase)(JobPhase::Completed);
    }
    Ok(())
}

enum ConflictAction {
    SkipAlreadyIdentical,
    WriteTo { target: PathBuf, overwrite: bool },
}

fn resolve_conflict(
    item: &PlannedFile,
    policy: ConflictPolicy,
    profile: IntegrityProfile,
    counters: &SharedCounters,
) -> Result<ConflictAction> {
    if !item.dest.exists() {
        return Ok(ConflictAction::WriteTo {
            target: item.dest.clone(),
            overwrite: false,
        });
    }

    match policy {
        ConflictPolicy::SkipIdentical => {
            let dest_meta = fs::metadata(&item.dest)?;
            if dest_meta.len() == item.size {
                if matches!(profile, IntegrityProfile::FastStream) {
                    return Ok(ConflictAction::SkipAlreadyIdentical);
                }
                let (src_h, _) =
                    compute_file_blake3_with_cancel(&item.src, Some(&counters.cancelled))?;
                let (dst_h, _) =
                    compute_file_blake3_with_cancel(&item.dest, Some(&counters.cancelled))?;
                if src_h == dst_h {
                    return Ok(ConflictAction::SkipAlreadyIdentical);
                }
            }
            Ok(ConflictAction::WriteTo {
                target: auto_rename_path(&item.dest),
                overwrite: false,
            })
        }
        ConflictPolicy::AutoRename => Ok(ConflictAction::WriteTo {
            target: auto_rename_path(&item.dest),
            overwrite: false,
        }),
        ConflictPolicy::SafeOverwrite => Ok(ConflictAction::WriteTo {
            target: item.dest.clone(),
            overwrite: true,
        }),
    }
}

fn transfer_single_small_file(
    item: &PlannedFile,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    journal: &JobJournal,
    fault_hook: Option<&crate::engine::integrity::FaultHook>,
) -> Result<()> {
    let action = resolve_conflict(item, conflict_policy, profile, counters)?;
    let (target_dest, overwrite) = match action {
        ConflictAction::SkipAlreadyIdentical => {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.skipped_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
            journal.record_committed(&item.rel_key, item.size, "identical-skip")?;
            if op == TransferOp::Move {
                let _ = fs::remove_file(&item.src);
            }
            return Ok(());
        }
        ConflictAction::WriteTo { target, overwrite } => (target, overwrite),
    };

    // Instant same-volume move (skipped when fault_hook is injected for integrity testing)
    if fault_hook.is_none()
        && op == TransferOp::Move
        && same_volume(&item.src, &target_dest)
        && !target_dest.exists()
    {
        if fs::rename(&item.src, &target_dest).is_ok() {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
            journal.record_committed(&item.rel_key, item.size, "same-volume-move")?;
            return Ok(());
        }
    }

    let part_path = part_path_for(&target_dest);
    let mut last_err = None;
    for attempt in 0..3 {
        if counters.cancelled.load(Ordering::Relaxed) {
            let _ = fs::remove_file(&part_path);
            bail!("Отменено");
        }
        match try_copy_small_once(
            item,
            &part_path,
            &target_dest,
            overwrite,
            profile,
            counters,
            fault_hook,
        ) {
            Ok(hash_hex) => {
                journal.record_committed(&item.rel_key, item.size, &hash_hex)?;
                counters.done_files.fetch_add(1, Ordering::Relaxed);
                counters.verified_files.fetch_add(1, Ordering::Relaxed);
                if op == TransferOp::Move {
                    fs::remove_file(&item.src).with_context(|| {
                        format!(
                            "Копия подтверждена, но не удалось удалить исходник {}",
                            item.src.display()
                        )
                    })?;
                }
                return Ok(());
            }
            Err(e) => {
                let _ = fs::remove_file(&part_path);
                let msg = format!("{e:#}");
                let is_integrity_err = msg.contains("КРИТИЧЕСКОЕ")
                    || msg.contains("Нарушение размера")
                    || msg.contains("Поврежд");
                last_err = Some(e);
                if is_integrity_err || attempt == 2 {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(120 * (attempt + 1) as u64));
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow!("Неизвестная ошибка передачи файла")))
}

fn try_copy_small_once(
    item: &PlannedFile,
    part_path: &Path,
    target_dest: &Path,
    overwrite: bool,
    profile: IntegrityProfile,
    counters: &SharedCounters,
    fault_hook: Option<&crate::engine::integrity::FaultHook>,
) -> Result<String> {
    let mut src_file = open_sequential_read(&item.src)?;
    let mut dst_file = create_preallocated_part(part_path, item.size)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; SMALL_BUF_SIZE];
    let mut written_total = 0u64;

    loop {
        if !wait_if_paused(counters) {
            drop(dst_file);
            let _ = fs::remove_file(part_path);
            bail!("Отменено");
        }
        let n = src_file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if !matches!(profile, IntegrityProfile::FastStream) {
            hasher.update(&buf[..n]);
        }
        dst_file.write_all(&buf[..n])?;
        written_total += n as u64;
        counters.done_bytes.fetch_add(n as u64, Ordering::Relaxed);
    }

    flush_and_close(dst_file)?;

    let expected_hash = if matches!(profile, IntegrityProfile::FastStream) {
        None
    } else {
        Some(hasher.finalize())
    };

    let verified = match verify_and_commit_part(
        part_path,
        target_dest,
        written_total,
        expected_hash,
        profile,
        item.mtime,
        overwrite,
        Some(&counters.cancelled),
        fault_hook,
    ) {
        Ok(h) => h,
        Err(e) => {
            counters.done_bytes.fetch_sub(written_total.min(counters.done_bytes.load(Ordering::Relaxed)), Ordering::Relaxed);
            return Err(e);
        }
    };

    Ok(verified.to_hex().to_string())
}

fn transfer_single_large_file(
    item: &PlannedFile,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    chunk_bytes: usize,
    counters: &SharedCounters,
    journal: &JobJournal,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let action = resolve_conflict(item, conflict_policy, profile, counters)?;
    let (target_dest, overwrite) = match action {
        ConflictAction::SkipAlreadyIdentical => {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.skipped_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
            journal.record_committed(&item.rel_key, item.size, "identical-skip")?;
            if op == TransferOp::Move {
                let _ = fs::remove_file(&item.src);
            }
            return Ok(());
        }
        ConflictAction::WriteTo { target, overwrite } => (target, overwrite),
    };

    // Instant same-volume move (skipped when fault_hook is injected for integrity testing)
    if hooks.fault_hook.is_none()
        && op == TransferOp::Move
        && same_volume(&item.src, &target_dest)
        && !target_dest.exists()
    {
        if fs::rename(&item.src, &target_dest).is_ok() {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
            journal.record_committed(&item.rel_key, item.size, "same-volume-move")?;
            return Ok(());
        }
    }

    let part_path = part_path_for(&target_dest);
    let src_path = item.src.clone();
    let expected_size = item.size;
    let compute_hash = !matches!(profile, IntegrityProfile::FastStream);
    let counters_reader = Arc::clone(counters);

    let (tx, rx) = bounded::<Vec<u8>>(3);
    let reader_handle = std::thread::spawn(move || -> Result<(Option<blake3::Hash>, u64)> {
        let mut src_file = open_sequential_read(&src_path)?;
        let mut hasher = blake3::Hasher::new();
        let mut total_read = 0u64;
        loop {
            if !wait_if_paused(&counters_reader) {
                bail!("Отменено");
            }
            let mut buf = vec![0u8; chunk_bytes];
            let mut filled = 0usize;
            while filled < chunk_bytes {
                let n = src_file.read(&mut buf[filled..])?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            buf.truncate(filled);
            if compute_hash {
                if filled >= 128 * 1024 {
                    hasher.update_rayon(&buf);
                } else {
                    hasher.update(&buf);
                }
            }
            total_read += filled as u64;
            if tx.send(buf).is_err() {
                bail!("Канал записи закрыт");
            }
        }
        Ok((
            if compute_hash {
                Some(hasher.finalize())
            } else {
                None
            },
            total_read,
        ))
    });

    let mut dst_file = create_preallocated_part(&part_path, expected_size)?;
    let mut written_total = 0u64;
    let mut write_err: Option<anyhow::Error> = None;

    for chunk in rx {
        if !wait_if_paused(counters) {
            write_err = Some(anyhow!("Отменено"));
            break;
        }
        // Write in 512 KB slices so UI speed graph stays smooth on large chunks
        for sub in chunk.chunks(512 * 1024) {
            if let Err(e) = dst_file.write_all(sub) {
                write_err = Some(e.into());
                break;
            }
            written_total += sub.len() as u64;
            counters.done_bytes.fetch_add(sub.len() as u64, Ordering::Relaxed);
        }
        if write_err.is_some() {
            break;
        }
    }

    if let Some(e) = write_err {
        drop(dst_file);
        let _ = fs::remove_file(&part_path);
        let _ = reader_handle.join();
        return Err(e);
    }

    if let Err(e) = flush_and_close(dst_file) {
        let _ = fs::remove_file(&part_path);
        let _ = reader_handle.join();
        return Err(e);
    }

    let (expected_hash, read_total) = match reader_handle.join() {
        Ok(Ok(res)) => res,
        Ok(Err(e)) => {
            let _ = fs::remove_file(&part_path);
            return Err(e);
        }
        Err(_) => {
            let _ = fs::remove_file(&part_path);
            bail!("Поток чтения завершился аварийно");
        }
    };

    if read_total != written_total {
        let _ = fs::remove_file(&part_path);
        bail!("Несовпадение прочитанных и записанных байт: {read_total} != {written_total}");
    }

    (hooks.on_phase)(JobPhase::Verifying);
    let verified_hash = verify_and_commit_part(
        &part_path,
        &target_dest,
        read_total,
        expected_hash,
        profile,
        item.mtime,
        overwrite,
        Some(&counters.cancelled),
        hooks.fault_hook.as_deref(),
    )?;

    journal.record_committed(&item.rel_key, read_total, &verified_hash.to_hex())?;
    counters.done_files.fetch_add(1, Ordering::Relaxed);
    counters.verified_files.fetch_add(1, Ordering::Relaxed);

    if op == TransferOp::Move {
        fs::remove_file(&item.src).with_context(|| {
            format!(
                "Копия подтверждена, но не удалось удалить исходник {}",
                item.src.display()
            )
        })?;
    }

    Ok(())
}

fn remove_empty_dirs_bottom_up(root: &Path) {
    let mut dirs: Vec<PathBuf> = WalkDir::new(root)
        .follow_links(false)
        .into_iter()
        .flatten()
        .filter(|e| e.file_type().is_dir())
        .map(|e| e.path().to_path_buf())
        .collect();
    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for d in dirs {
        let _ = fs::remove_dir(d);
    }
}
