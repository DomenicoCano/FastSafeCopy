use crate::engine::disk_transfer::{auto_rename_path, PlannedFile, TransferRuntimeHooks};
use crate::engine::integrity::{
    create_preallocated_part, flush_and_close, part_path_for, verify_and_commit_part, FaultHook,
};
use crate::engine::journal::JobJournal;
use crate::hardware::disk_probe::query_file_starting_lcn;
use crate::types::{
    format_bytes, wait_if_paused, ConflictPolicy, IntegrityProfile, JobPhase, SharedCounters,
};
use anyhow::{anyhow, bail, Context, Result};
use crossbeam_channel::bounded;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Optional hook invoked before reading `(src_path, offset, read_len)` to simulate bad sectors in tests.
pub type ReadFaultHook = dyn Fn(&Path, u64, usize) -> std::io::Result<()> + Send + Sync;

pub const REPORT_FILENAME: &str = "_ОТЧЁТ_МИГРАЦИИ_HDD.txt";

const FILE_FLAG_SEQUENTIAL_SCAN: u32 = 0x0800_0000;
const STREAM_CHUNK: usize = 4 * 1024 * 1024;
const MEDIUM_STEP: usize = 64 * 1024;
const SECTOR_STEP: usize = 4096;
const LARGE_PIPE_THRESHOLD: u64 = 2 * 1024 * 1024;
const MAX_REPORTED_RANGES: usize = 16;

#[derive(Debug, Clone)]
pub struct SalvagedFileRecord {
    pub rel_key: String,
    pub total_size: u64,
    pub damaged_bytes: u64,
    pub bad_ranges: Vec<(u64, usize)>,
}

/// Open a local file with `FILE_FLAG_SEQUENTIAL_SCAN` so Windows uses sequential prefetching.
pub fn open_sequential_read(path: &Path) -> std::io::Result<File> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }
    #[cfg(not(windows))]
    {
        File::open(path)
    }
}

/// Sort files for a single smooth outer-to-inner sweep of HDD heads:
/// 0. Tiny MFT-resident files (`lcn == None && size <= 1024`) read warm from MFT cache.
/// 1. Non-resident files sorted strictly ascending by physical `Starting LCN`.
/// 2. Remaining files without LCN info sorted by path.
pub fn sort_files_by_physical_lcn(files: &mut [PlannedFile], cancel: &AtomicBool) {
    let mut keys: Vec<(u8, u64, usize)> = Vec::with_capacity(files.len());
    for (idx, item) in files.iter().enumerate() {
        let lcn = if cancel.load(Ordering::Relaxed) {
            None
        } else {
            query_file_starting_lcn(&item.src)
        };
        let (bucket, sort_lcn) = match lcn {
            Some(v) => (1u8, v),
            None if item.size <= 1024 => (0u8, 0u64),
            None => (2u8, 0u64),
        };
        keys.push((bucket, sort_lcn, idx));
    }

    keys.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| files[a.2].src.cmp(&files[b.2].src))
    });

    let ordered: Vec<PlannedFile> = keys.into_iter().map(|(_, _, i)| files[i].clone()).collect();
    for (slot, val) in files.iter_mut().zip(ordered.into_iter()) {
        *slot = val;
    }
}

enum RescueConflictAction {
    SkipAlreadyIdentical,
    WriteTo { target: PathBuf, overwrite: bool },
}

fn mtime_matches_within_2s(src_mtime: Option<SystemTime>, dst_mtime: Option<SystemTime>) -> bool {
    let (Some(a), Some(b)) = (src_mtime, dst_mtime) else {
        return false;
    };
    let diff = a
        .duration_since(b)
        .or_else(|_| b.duration_since(a))
        .unwrap_or(Duration::from_secs(u64::MAX));
    diff <= Duration::from_secs(2)
}

/// Gentle conflict check that NEVER re-reads source file bytes from an aging HDD when skipping identical files.
fn resolve_rescue_conflict(item: &PlannedFile, policy: ConflictPolicy) -> Result<RescueConflictAction> {
    if !item.dest.exists() {
        return Ok(RescueConflictAction::WriteTo {
            target: item.dest.clone(),
            overwrite: false,
        });
    }

    match policy {
        ConflictPolicy::SkipIdentical => {
            let dest_meta = fs::metadata(&item.dest)?;
            if dest_meta.len() == item.size
                && mtime_matches_within_2s(item.mtime, dest_meta.modified().ok())
            {
                return Ok(RescueConflictAction::SkipAlreadyIdentical);
            }
            Ok(RescueConflictAction::WriteTo {
                target: auto_rename_path(&item.dest),
                overwrite: false,
            })
        }
        ConflictPolicy::AutoRename => Ok(RescueConflictAction::WriteTo {
            target: auto_rename_path(&item.dest),
            overwrite: false,
        }),
        ConflictPolicy::SafeOverwrite => Ok(RescueConflictAction::WriteTo {
            target: item.dest.clone(),
            overwrite: true,
        }),
    }
}

fn read_exact_up_to(
    file: &mut File,
    src_path: &Path,
    offset: u64,
    buf: &mut [u8],
    seek_first: bool,
    hook: Option<&ReadFaultHook>,
) -> std::io::Result<usize> {
    if seek_first {
        file.seek(SeekFrom::Start(offset))?;
    }
    if let Some(h) = hook {
        h(src_path, offset, buf.len())?;
    }
    let mut filled = 0usize;
    while filled < buf.len() {
        let n = file.read(&mut buf[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

struct RescueReadOutcome {
    total_read: u64,
    expected_hash: blake3::Hash,
    damaged_bytes: u64,
    bad_ranges: Vec<(u64, usize)>,
}

fn emit_block<F>(
    block: &[u8],
    hasher: &mut blake3::Hasher,
    sink: &mut F,
) -> Result<()>
where
    F: FnMut(Vec<u8>) -> Result<()>,
{
    if block.is_empty() {
        return Ok(());
    }
    if block.len() >= 128 * 1024 {
        hasher.update_rayon(block);
    } else {
        hasher.update(block);
    }
    sink(block.to_vec())
}

/// Read an entire source file sequentially, dropping to `64 KB -> 4 KB` adaptive retries
/// and zero-filling permanently dead 4 KB sectors instead of aborting the whole file.
fn read_source_with_salvage<F>(
    src_path: &Path,
    expected_size: u64,
    counters: &SharedCounters,
    read_fault_hook: Option<&ReadFaultHook>,
    mut sink: F,
) -> Result<RescueReadOutcome>
where
    F: FnMut(Vec<u8>) -> Result<()>,
{
    let mut src_file = open_sequential_read(src_path)
        .with_context(|| format!("Не удалось открыть исходник {}", src_path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut offset = 0u64;
    let mut damaged_bytes = 0u64;
    let mut bad_ranges: Vec<(u64, usize)> = Vec::new();
    let mut need_seek = false;

    let window_sleep = if read_fault_hook.is_some() {
        Duration::from_millis(15)
    } else {
        Duration::from_millis(150)
    };
    let sector_sleep = if read_fault_hook.is_some() {
        Duration::from_millis(5)
    } else {
        Duration::from_millis(80)
    };

    while offset < expected_size {
        if !wait_if_paused(counters) {
            bail!("Отменено");
        }
        let win_len = (expected_size - offset).min(STREAM_CHUNK as u64) as usize;
        let mut buf = vec![0u8; win_len];

        match read_exact_up_to(
            &mut src_file,
            src_path,
            offset,
            &mut buf,
            need_seek,
            read_fault_hook,
        ) {
            Ok(n) if n > 0 => {
                buf.truncate(n);
                need_seek = false;
                if n >= 128 * 1024 {
                    hasher.update_rayon(&buf);
                } else {
                    hasher.update(&buf);
                }
                sink(buf)?;
                offset += n as u64;
                if n < win_len && offset < expected_size {
                    // Unexpected early EOF: record remaining unreadable bytes or stop if file shrank.
                    break;
                }
            }
            Ok(_) => {
                break;
            }
            Err(_) => {
                // Bad region encountered inside [offset .. offset + win_len).
                std::thread::sleep(window_sleep);
                let win_end = offset + win_len as u64;
                let mut med_off = offset;

                while med_off < win_end {
                    if !wait_if_paused(counters) {
                        bail!("Отменено");
                    }
                    let med_len = (win_end - med_off).min(MEDIUM_STEP as u64) as usize;
                    let mut med_buf = vec![0u8; med_len];

                    match read_exact_up_to(
                        &mut src_file,
                        src_path,
                        med_off,
                        &mut med_buf,
                        true,
                        read_fault_hook,
                    ) {
                        Ok(n) if n > 0 => {
                            med_buf.truncate(n);
                            emit_block(&med_buf, &mut hasher, &mut sink)?;
                            med_off += n as u64;
                            if n < med_len {
                                break;
                            }
                        }
                        Ok(_) => {
                            break;
                        }
                        Err(_) => {
                            // Drop down to 4 KB sector-by-sector salvage.
                            let med_end = med_off + med_len as u64;
                            let mut sec_off = med_off;
                            while sec_off < med_end {
                                if !wait_if_paused(counters) {
                                    bail!("Отменено");
                                }
                                let sec_len = (med_end - sec_off).min(SECTOR_STEP as u64) as usize;
                                let mut sec_buf = vec![0u8; sec_len];
                                let mut recovered = None;

                                for attempt in 0..2 {
                                    if attempt > 0 {
                                        std::thread::sleep(sector_sleep);
                                    }
                                    match read_exact_up_to(
                                        &mut src_file,
                                        src_path,
                                        sec_off,
                                        &mut sec_buf,
                                        true,
                                        read_fault_hook,
                                    ) {
                                        Ok(n) => {
                                            recovered = Some(n);
                                            break;
                                        }
                                        Err(_) => {}
                                    }
                                }

                                match recovered {
                                    Some(n) if n > 0 => {
                                        sec_buf.truncate(n);
                                        emit_block(&sec_buf, &mut hasher, &mut sink)?;
                                        sec_off += n as u64;
                                    }
                                    Some(_) => {
                                        break;
                                    }
                                    None => {
                                        // Permanently unreadable 4 KB sector -> zero-fill and continue!
                                        let zeros = vec![0u8; sec_len];
                                        emit_block(&zeros, &mut hasher, &mut sink)?;
                                        damaged_bytes += sec_len as u64;
                                        counters
                                            .damaged_bytes
                                            .fetch_add(sec_len as u64, Ordering::Relaxed);
                                        if bad_ranges.len() < MAX_REPORTED_RANGES {
                                            bad_ranges.push((sec_off, sec_len));
                                        }
                                        let _ = src_file.seek(SeekFrom::Start(sec_off + sec_len as u64));
                                        sec_off += sec_len as u64;
                                    }
                                }
                            }
                            med_off = med_end;
                        }
                    }
                }
                offset = win_end;
                need_seek = true;
            }
        }
    }

    Ok(RescueReadOutcome {
        total_read: offset,
        expected_hash: hasher.finalize(),
        damaged_bytes,
        bad_ranges,
    })
}

fn rollback_done_bytes(counters: &SharedCounters, written: u64) {
    let mut cur = counters.done_bytes.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(written);
        match counters
            .done_bytes
            .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

fn transfer_single_file_hdd_rescue(
    item: &PlannedFile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    journal: &JobJournal,
    hooks: &TransferRuntimeHooks,
) -> Result<Option<SalvagedFileRecord>> {
    let action = resolve_rescue_conflict(item, conflict_policy)?;
    let (target_dest, overwrite) = match action {
        RescueConflictAction::SkipAlreadyIdentical => {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.skipped_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            counters.done_bytes.fetch_add(item.size, Ordering::Relaxed);
            journal.record_committed(&item.rel_key, item.size, "gentle-skip-size-mtime")?;
            return Ok(None);
        }
        RescueConflictAction::WriteTo { target, overwrite } => (target, overwrite),
    };

    let part_path = part_path_for(&target_dest);
    let read_fault_hook = hooks.read_fault_hook.clone();
    let fault_hook: Option<&FaultHook> = hooks.fault_hook.as_deref();

    let (outcome, written_total) = if item.size >= LARGE_PIPE_THRESHOLD {
        // Large file: stream sequentially from HDD in 1 thread while SSD writes asynchronously.
        let src_path = item.src.clone();
        let expected_size = item.size;
        let counters_reader = Arc::clone(counters);
        let (tx, rx) = bounded::<Vec<u8>>(3);

        let reader_handle = std::thread::spawn(move || -> Result<RescueReadOutcome> {
            read_source_with_salvage(
                &src_path,
                expected_size,
                &counters_reader,
                read_fault_hook.as_deref(),
                move |chunk| {
                    if tx.send(chunk).is_err() {
                        bail!("Канал записи на SSD закрыт");
                    }
                    Ok(())
                },
            )
        });

        let mut dst_file = create_preallocated_part(&part_path, expected_size)?;
        let mut written = 0u64;
        let mut write_err: Option<anyhow::Error> = None;

        for chunk in rx {
            if !wait_if_paused(counters) {
                write_err = Some(anyhow!("Отменено"));
                break;
            }
            for sub in chunk.chunks(512 * 1024) {
                if let Err(e) = dst_file.write_all(sub) {
                    write_err = Some(e.into());
                    break;
                }
                written += sub.len() as u64;
                counters
                    .done_bytes
                    .fetch_add(sub.len() as u64, Ordering::Relaxed);
            }
            if write_err.is_some() {
                break;
            }
        }

        if let Some(e) = write_err {
            drop(dst_file);
            let _ = fs::remove_file(&part_path);
            let _ = reader_handle.join();
            rollback_done_bytes(counters, written);
            return Err(e);
        }

        if let Err(e) = flush_and_close(dst_file) {
            let _ = fs::remove_file(&part_path);
            let _ = reader_handle.join();
            rollback_done_bytes(counters, written);
            return Err(e);
        }

        let res = match reader_handle.join() {
            Ok(Ok(o)) => o,
            Ok(Err(e)) => {
                let _ = fs::remove_file(&part_path);
                rollback_done_bytes(counters, written);
                return Err(e);
            }
            Err(_) => {
                let _ = fs::remove_file(&part_path);
                rollback_done_bytes(counters, written);
                bail!("Поток щадящего чтения HDD завершился аварийно");
            }
        };
        (res, written)
    } else {
        // Small file: single-thread direct read -> write with zero thread spawn overhead.
        let mut dst_file = create_preallocated_part(&part_path, item.size)?;
        let mut written = 0u64;
        let res = match read_source_with_salvage(
            &item.src,
            item.size,
            counters,
            read_fault_hook.as_deref(),
            |chunk| {
                dst_file.write_all(&chunk)?;
                written += chunk.len() as u64;
                counters
                    .done_bytes
                    .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                Ok(())
            },
        ) {
            Ok(o) => o,
            Err(e) => {
                drop(dst_file);
                let _ = fs::remove_file(&part_path);
                rollback_done_bytes(counters, written);
                return Err(e);
            }
        };
        if let Err(e) = flush_and_close(dst_file) {
            let _ = fs::remove_file(&part_path);
            rollback_done_bytes(counters, written);
            return Err(e);
        }
        (res, written)
    };

    if outcome.total_read != written_total {
        let _ = fs::remove_file(&part_path);
        rollback_done_bytes(counters, written_total);
        bail!(
            "Несовпадение прочитанных и записанных байт: {} != {}",
            outcome.total_read,
            written_total
        );
    }

    (hooks.on_phase)(JobPhase::Verifying);
    let verified_hash = match verify_and_commit_part(
        &part_path,
        &target_dest,
        written_total,
        Some(outcome.expected_hash),
        IntegrityProfile::HddRescueToSsd,
        item.mtime,
        overwrite,
        Some(&counters.cancelled),
        fault_hook,
    ) {
        Ok(h) => h,
        Err(e) => {
            rollback_done_bytes(counters, written_total);
            return Err(e);
        }
    };

    counters.done_files.fetch_add(1, Ordering::Relaxed);
    counters.verified_files.fetch_add(1, Ordering::Relaxed);

    if outcome.damaged_bytes > 0 {
        counters.salvaged_files.fetch_add(1, Ordering::Relaxed);
        let note = format!("salvaged:{}:bad={}", verified_hash.to_hex(), outcome.damaged_bytes);
        journal.record_committed(&item.rel_key, written_total, &note)?;
        (hooks.on_error)(&format!(
            "🛟 Спасён с заменой битых секторов ({} Б): {}",
            outcome.damaged_bytes, item.rel_key
        ));
        Ok(Some(SalvagedFileRecord {
            rel_key: item.rel_key.clone(),
            total_size: written_total,
            damaged_bytes: outcome.damaged_bytes,
            bad_ranges: outcome.bad_ranges,
        }))
    } else {
        journal.record_committed(&item.rel_key, written_total, &verified_hash.to_hex())?;
        Ok(None)
    }
}

fn write_migration_report(
    dest_dir: &Path,
    total_planned: u64,
    intact_verified: u64,
    skipped_files: u64,
    salvaged: &[SalvagedFileRecord],
    total_damaged_bytes: u64,
    unreadable_errors: &[String],
) -> Result<PathBuf> {
    let report_path = dest_dir.join(REPORT_FILENAME);
    let ts_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    let mut out = String::new();
    out.push_str("FastSafeCopy — Отчёт щадящей миграции Старый HDD -> SSD\r\n");
    out.push_str("======================================================\r\n");
    out.push_str(&format!("Метка времени (UNIX сек): {ts_sec}\r\n"));
    out.push_str(&format!("Папка назначения (SSD): {}\r\n\r\n", dest_dir.display()));

    out.push_str("Сводка:\r\n");
    out.push_str(&format!("  Всего файлов в плане:              {total_planned}\r\n"));
    out.push_str(&format!("  Скопировано 100% бит-в-бит (SSD):  {intact_verified}\r\n"));
    out.push_str(&format!("  Пропущено (уже на SSD без чтения): {skipped_files}\r\n"));
    out.push_str(&format!("  Частично спасено (обход битых):    {}\r\n", salvaged.len()));
    out.push_str(&format!(
        "  Всего заменено битых байт (0x00):  {} ({})\r\n",
        total_damaged_bytes,
        format_bytes(total_damaged_bytes)
    ));
    out.push_str(&format!("  Недоступных файлов/папок:          {}\r\n\r\n", unreadable_errors.len()));

    if !salvaged.is_empty() {
        out.push_str("Частично спасённые файлы (здоровые блоки сохранены, битые 4 КБ заменены нулями):\r\n");
        for rec in salvaged {
            let ranges = rec
                .bad_ranges
                .iter()
                .map(|(off, len)| format!("0x{off:X} ({len} Б)"))
                .collect::<Vec<_>>()
                .join(", ");
            out.push_str(&format!(
                "  - {} | размер: {} Б | повреждено: {} Б ({}) | смещения: {}\r\n",
                rec.rel_key,
                rec.total_size,
                rec.damaged_bytes,
                format_bytes(rec.damaged_bytes),
                if ranges.is_empty() { "-" } else { &ranges }
            ));
        }
        out.push_str("\r\n");
    }

    if !unreadable_errors.is_empty() {
        out.push_str("Недоступные папки и файлы (пропущены без остановки миграции):\r\n");
        for err in unreadable_errors {
            out.push_str(&format!("  - {err}\r\n"));
        }
        out.push_str("\r\n");
    }

    out.push_str("Исходный старый диск работал строго в режиме чтения (ни один файл не удалён).\r\n");
    fs::write(&report_path, out.as_bytes())?;
    Ok(report_path)
}

/// Execute a single-threaded, LCN-ordered HDD -> SSD rescue transfer.
/// Source files are NEVER deleted in this mode regardless of requested `TransferOp`.
pub fn execute_hdd_rescue_lane(
    dest_dir: &Path,
    mut remaining_files: Vec<PlannedFile>,
    conflict_policy: ConflictPolicy,
    scan_errors: &[String],
    counters: &SharedCounters,
    journal: &JobJournal,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    (hooks.on_phase)(JobPhase::Preparing);
    sort_files_by_physical_lcn(&mut remaining_files, &counters.cancelled);

    let mut salvaged_records: Vec<SalvagedFileRecord> = Vec::new();
    let mut unreadable_errors: Vec<String> = scan_errors.to_vec();

    (hooks.on_phase)(JobPhase::Transferring);

    for item in &remaining_files {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(&item.rel_key);
        match transfer_single_file_hdd_rescue(item, conflict_policy, counters, journal, hooks) {
            Ok(Some(rec)) => {
                salvaged_records.push(rec);
            }
            Ok(None) => {}
            Err(e) => {
                let msg = format!("{}: {e:#}", item.rel_key);
                unreadable_errors.push(msg.clone());
                counters.failed_files.fetch_add(1, Ordering::Relaxed);
                (hooks.on_error)(&msg);
            }
        }
        (hooks.on_phase)(JobPhase::Transferring);
    }

    let total_planned = counters.total_files.load(Ordering::Relaxed);
    let skipped = counters.skipped_files.load(Ordering::Relaxed);
    let verified = counters.verified_files.load(Ordering::Relaxed);
    let salvaged_cnt = counters.salvaged_files.load(Ordering::Relaxed);
    let damaged_bytes = counters.damaged_bytes.load(Ordering::Relaxed);
    let intact = verified.saturating_sub(skipped).saturating_sub(salvaged_cnt);

    let _ = write_migration_report(
        dest_dir,
        total_planned,
        intact,
        skipped,
        &salvaged_records,
        damaged_bytes,
        &unreadable_errors,
    );

    Ok(())
}
