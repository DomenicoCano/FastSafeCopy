use crate::types::IntegrityProfile;
use anyhow::{anyhow, bail, Context, Result};
use std::alloc::{alloc, dealloc, Layout};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;
use windows::core::PCWSTR;
use windows::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
use windows::Win32::Storage::FileSystem::{
    CreateFileW, ReadFile, FILE_FLAG_NO_BUFFERING, FILE_FLAG_SEQUENTIAL_SCAN, FILE_GENERIC_READ,
    FILE_SHARE_READ, OPEN_EXISTING,
};

pub type FaultHook = dyn Fn(&Path) -> Result<()> + Send + Sync;

struct AlignedBuffer {
    ptr: *mut u8,
    layout: Layout,
}

impl AlignedBuffer {
    fn new(size: usize, align: usize) -> Result<Self> {
        let layout = Layout::from_size_align(size, align)
            .map_err(|e| anyhow!("Неверный alignment буфера: {e}"))?;
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            bail!("Не удалось выделить выровненный буфер {size} байт");
        }
        Ok(Self { ptr, layout })
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        unsafe { dealloc(self.ptr, self.layout) }
    }
}

fn to_wide_null(path: &Path) -> Vec<u16> {
    OsStr::new(path).encode_wide().chain(Some(0)).collect()
}

pub fn part_path_for(final_path: &Path) -> PathBuf {
    let mut name = final_path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".fscpart");
    final_path.with_file_name(name)
}

pub fn old_backup_path_for(final_path: &Path) -> PathBuf {
    let mut name = final_path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".fscold");
    final_path.with_file_name(name)
}

pub fn compute_file_blake3(path: &Path) -> Result<(blake3::Hash, u64)> {
    let mut f = File::open(path)
        .with_context(|| format!("Не удалось открыть файл для хеширования: {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        if n >= 2 * 1024 * 1024 {
            hasher.update_rayon(&buf[..n]);
        } else {
            hasher.update(&buf[..n]);
        }
    }
    Ok((hasher.finalize(), total))
}

pub fn compute_file_sha256_hex(path: &Path) -> Result<(String, u64)> {
    use sha2::{Digest, Sha256};
    let mut f = File::open(path)
        .with_context(|| format!("Не удалось открыть файл для SHA-256: {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        hasher.update(&buf[..n]);
    }
    Ok((hex::encode(hasher.finalize()), total))
}

/// Read file bypassing Windows RAM cache (`FILE_FLAG_NO_BUFFERING`) and compute BLAKE3.
/// Falls back to standard buffered read if the filesystem rejects NO_BUFFERING.
pub fn compute_file_blake3_nocache(
    path: &Path,
    expected_size: u64,
    cancel: Option<&AtomicBool>,
) -> Result<(blake3::Hash, u64)> {
    if expected_size == 0 {
        let meta = fs::metadata(path)?;
        if meta.len() != 0 {
            bail!(
                "Ожидался пустой файл, но размер на диске {} байт",
                meta.len()
            );
        }
        return Ok((blake3::Hasher::new().finalize(), 0));
    }

    let wide = to_wide_null(path);
    let handle: HANDLE = unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            FILE_GENERIC_READ.0,
            FILE_SHARE_READ,
            None,
            OPEN_EXISTING,
            FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN,
            None,
        )
    }
    .unwrap_or(INVALID_HANDLE_VALUE);

    if handle == INVALID_HANDLE_VALUE || handle.is_invalid() {
        return compute_file_blake3_with_cancel(path, cancel);
    }

    struct HandleGuard(HANDLE);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            unsafe {
                let _ = CloseHandle(self.0);
            }
        }
    }
    let _guard = HandleGuard(handle);

    const SECTOR_ALIGN: usize = 4096;
    const BUF_SIZE: usize = 4 * 1024 * 1024;
    let mut aligned = AlignedBuffer::new(BUF_SIZE, SECTOR_ALIGN)?;
    let mut hasher = blake3::Hasher::new();
    let mut total_read = 0u64;

    loop {
        if let Some(c) = cancel {
            if c.load(Ordering::Relaxed) {
                bail!("Операция отменена пользователем");
            }
        }

        let mut bytes_read = 0u32;
        let slice = aligned.as_mut_slice();
        let res = unsafe {
            ReadFile(
                handle,
                Some(slice),
                Some(&mut bytes_read),
                None,
            )
        };
        if res.is_err() {
            // Fallback to buffered verification if NO_BUFFERING read fails (e.g. non-4K sector alignment quirk)
            drop(_guard);
            return compute_file_blake3_with_cancel(path, cancel);
        }
        if bytes_read == 0 {
            break;
        }
        let valid = (bytes_read as u64).min(expected_size.saturating_sub(total_read)) as usize;
        if valid > 0 {
            let chunk = &slice[..valid];
            if valid >= 2 * 1024 * 1024 {
                hasher.update_rayon(chunk);
            } else {
                hasher.update(chunk);
            }
            total_read += valid as u64;
        }
        if total_read >= expected_size {
            break;
        }
    }

    let disk_len = fs::metadata(path)?.len();
    if disk_len != expected_size {
        bail!(
            "Размер файла на диске ({disk_len}) не совпадает с ожидаемым ({expected_size})"
        );
    }

    Ok((hasher.finalize(), total_read))
}

pub fn compute_file_blake3_with_cancel(
    path: &Path,
    cancel: Option<&AtomicBool>,
) -> Result<(blake3::Hash, u64)> {
    let mut f = File::open(path)
        .with_context(|| format!("Не удалось открыть файл для проверки: {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 2 * 1024 * 1024];
    let mut total = 0u64;
    loop {
        if let Some(c) = cancel {
            if c.load(Ordering::Relaxed) {
                bail!("Операция отменена пользователем");
            }
        }
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        if n >= 2 * 1024 * 1024 {
            hasher.update_rayon(&buf[..n]);
        } else {
            hasher.update(&buf[..n]);
        }
    }
    Ok((hasher.finalize(), total))
}

/// Basic container integrity check for common smartphone media formats (.jpg/.png/.mp4/.mov).
pub fn validate_media_container(path: &Path, original_ext_hint: Option<&str>) -> Result<()> {
    let ext = original_ext_hint
        .map(|s| s.to_ascii_lowercase())
        .or_else(|| {
            path.extension()
                .and_then(|e| e.to_str())
                .map(|s| s.to_ascii_lowercase())
        })
        .unwrap_or_default();

    if ext.is_empty() {
        return Ok(());
    }

    let meta = fs::metadata(path)?;
    let len = meta.len();
    if len == 0 {
        return Ok(());
    }

    let mut f = File::open(path)?;
    match ext.as_str() {
        "jpg" | "jpeg" => {
            if len < 4 {
                bail!("Файл JPEG слишком мал ({len} Б)");
            }
            let mut head = [0u8; 2];
            f.read_exact(&mut head)?;
            if head != [0xFF, 0xD8] {
                bail!("Повреждён заголовок JPEG (нет маркера SOI 0xFFD8)");
            }
            f.seek(SeekFrom::End(-2))?;
            let mut tail = [0u8; 2];
            f.read_exact(&mut tail)?;
            if tail != [0xFF, 0xD9] {
                // Some camera JPEGs have trailing zero padding or EXIF; scan last 64 bytes for FFD9
                let scan_len = len.min(64) as usize;
                f.seek(SeekFrom::End(-(scan_len as i64)))?;
                let mut buf = vec![0u8; scan_len];
                f.read_exact(&mut buf)?;
                if !buf.windows(2).any(|w| w == [0xFF, 0xD9]) {
                    bail!("JPEG файл обрезан (нет завершающего маркера EOI 0xFFD9)");
                }
            }
        }
        "png" => {
            if len < 16 {
                bail!("Файл PNG слишком мал ({len} Б)");
            }
            let mut sig = [0u8; 8];
            f.read_exact(&mut sig)?;
            if sig != [137, 80, 78, 71, 13, 10, 26, 10] {
                bail!("Повреждена сигнатура PNG");
            }
            let scan_len = len.min(64) as usize;
            f.seek(SeekFrom::End(-(scan_len as i64)))?;
            let mut buf = vec![0u8; scan_len];
            f.read_exact(&mut buf)?;
            if !buf.windows(4).any(|w| w == b"IEND") {
                bail!("PNG файл обрезан (нет блока IEND)");
            }
        }
        "mp4" | "mov" | "m4v" | "3gp" => {
            if len < 12 {
                bail!("Видеофайл {ext} слишком мал ({len} Б)");
            }
            let mut head = [0u8; 16];
            let n = f.read(&mut head)?;
            if n < 8 || &head[4..8] != b"ftyp" {
                bail!("Повреждён заголовок MP4/MOV (отсутствует атом ftyp)");
            }
        }
        _ => {}
    }
    Ok(())
}

/// Verify a written `.fscpart` file according to the selected `IntegrityProfile`.
pub fn verify_written_file(
    part_path: &Path,
    expected_size: u64,
    expected_blake3: Option<blake3::Hash>,
    profile: IntegrityProfile,
    original_ext_hint: Option<&str>,
    cancel: Option<&AtomicBool>,
) -> Result<blake3::Hash> {
    let actual_size = fs::metadata(part_path)
        .with_context(|| format!("Не найден временный файл для проверки: {}", part_path.display()))?
        .len();

    if actual_size != expected_size {
        bail!(
            "Нарушение размера файла {}: ожидалось {expected_size} Б, записано {actual_size} Б",
            part_path.display()
        );
    }

    match profile {
        IntegrityProfile::FastStream => {
            Ok(expected_blake3.unwrap_or_else(|| blake3::Hasher::new().finalize()))
        }
        IntegrityProfile::StrictBlake3 | IntegrityProfile::HddRescueToSsd => {
            let (actual_hash, read_len) = compute_file_blake3_with_cancel(part_path, cancel)?;
            if read_len != expected_size {
                bail!("Несовпадение прочитанного размера при проверке BLAKE3: {read_len} != {expected_size}");
            }
            if let Some(exp) = expected_blake3 {
                if actual_hash != exp {
                    bail!(
                        "КРИТИЧЕСКОЕ НЕСОВПАДЕНИЕ ХЕША BLAKE3 для {} (ожидалось {}, получено {})",
                        part_path.display(),
                        exp.to_hex(),
                        actual_hash.to_hex()
                    );
                }
            }
            Ok(actual_hash)
        }
        IntegrityProfile::ParanoidNoCache => {
            let (actual_hash, read_len) =
                compute_file_blake3_nocache(part_path, expected_size, cancel)?;
            if read_len != expected_size {
                bail!("Несовпадение прочитанного размера при No-Cache проверке: {read_len} != {expected_size}");
            }
            if let Some(exp) = expected_blake3 {
                if actual_hash != exp {
                    bail!(
                        "КРИТИЧЕСКОЕ НЕСОВПАДЕНИЕ ХЕША BLAKE3 (No-Cache) для {} (ожидалось {}, получено {})",
                        part_path.display(),
                        exp.to_hex(),
                        actual_hash.to_hex()
                    );
                }
            }
            validate_media_container(part_path, original_ext_hint)?;
            Ok(actual_hash)
        }
    }
}

/// Flush file buffers, run optional fault hook (for testing), verify written file,
/// and atomically commit `.fscpart` -> `final_path`.
/// If verification fails, `.fscpart` is removed and `final_path` / source are never modified.
pub fn verify_and_commit_part(
    part_path: &Path,
    final_path: &Path,
    expected_size: u64,
    expected_blake3: Option<blake3::Hash>,
    profile: IntegrityProfile,
    mtime: Option<SystemTime>,
    overwrite: bool,
    cancel: Option<&AtomicBool>,
    fault_hook: Option<&FaultHook>,
) -> Result<blake3::Hash> {
    if let Some(hook) = fault_hook {
        hook(part_path)?;
    }

    let ext_hint = final_path.extension().and_then(|e| e.to_str());
    let verified_hash = match verify_written_file(
        part_path,
        expected_size,
        expected_blake3,
        profile,
        ext_hint,
        cancel,
    ) {
        Ok(h) => h,
        Err(e) => {
            let _ = fs::remove_file(part_path);
            return Err(e);
        }
    };

    if let Err(e) = commit_part_file(part_path, final_path, mtime, overwrite) {
        let _ = fs::remove_file(part_path);
        return Err(e);
    }

    Ok(verified_hash)
}

pub fn commit_part_file(
    part_path: &Path,
    final_path: &Path,
    mtime: Option<SystemTime>,
    overwrite: bool,
) -> Result<()> {
    if let Some(mt) = mtime {
        if let Ok(f) = OpenOptions::new().write(true).open(part_path) {
            let _ = f.set_modified(mt);
        }
    }

    if final_path.exists() {
        if !overwrite {
            bail!(
                "Целевой файл уже существует и перезапись отключена: {}",
                final_path.display()
            );
        }
        let backup = old_backup_path_for(final_path);
        let _ = fs::remove_file(&backup);
        fs::rename(final_path, &backup).with_context(|| {
            format!(
                "Не удалось временно переместить существующий файл {}",
                final_path.display()
            )
        })?;
        match fs::rename(part_path, final_path) {
            Ok(()) => {
                let _ = fs::remove_file(&backup);
                Ok(())
            }
            Err(e) => {
                let _ = fs::rename(&backup, final_path);
                Err(e).with_context(|| {
                    format!(
                        "Не удалось переименовать {} в {}",
                        part_path.display(),
                        final_path.display()
                    )
                })
            }
        }
    } else {
        fs::rename(part_path, final_path).with_context(|| {
            format!(
                "Не удалось зафиксировать файл {} -> {}",
                part_path.display(),
                final_path.display()
            )
        })
    }
}

pub fn flush_and_close(file: File) -> Result<()> {
    file.sync_all()
        .context("Ошибка аппаратного сброса кэша на диск (FlushFileBuffers)")?;
    drop(file);
    Ok(())
}

pub fn create_preallocated_part(part_path: &Path, expected_size: u64) -> Result<File> {
    if let Some(parent) = part_path.parent() {
        if !parent.exists() {
            fs::create_dir_all(parent)?;
        }
    }
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(part_path)
        .with_context(|| format!("Не удалось создать временный файл {}", part_path.display()))?;
    if expected_size > 0 {
        let _ = file.set_len(expected_size);
    }
    Ok(file)
}
