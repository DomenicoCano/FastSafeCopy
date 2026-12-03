use crate::engine::classifier::{classify_path, resolve_split_rel_path, CategoryFilter};
use crate::engine::disk_transfer::TransferRuntimeHooks;
use crate::engine::integrity::{
    create_preallocated_part, flush_and_close, part_path_for, verify_and_commit_part,
};
use crate::phone::PhoneEntry;
use crate::types::{
    wait_if_paused, ConflictPolicy, IntegrityProfile, JobPhase, MtpSourceItem, SharedCounters,
    TransferOp,
};
use anyhow::{anyhow, bail, Context, Result};
use std::collections::VecDeque;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use windows::core::{PCWSTR, PROPVARIANT, PWSTR};
use windows::Win32::Devices::PortableDevices::{
    IPortableDevice, IPortableDeviceContent, IPortableDeviceKeyCollection, IPortableDeviceManager,
    IPortableDevicePropVariantCollection, IPortableDeviceValues, PortableDeviceFTM,
    PortableDeviceKeyCollection, PortableDeviceManager, PortableDevicePropVariantCollection,
    PortableDeviceValues, PORTABLE_DEVICE_DELETE_NO_RECURSION, WPD_CLIENT_MAJOR_VERSION,
    WPD_CLIENT_MINOR_VERSION, WPD_CLIENT_NAME, WPD_CLIENT_REVISION,
    WPD_CLIENT_SECURITY_QUALITY_OF_SERVICE, WPD_CONTENT_TYPE_FOLDER,
    WPD_CONTENT_TYPE_FUNCTIONAL_OBJECT, WPD_DEVICE_OBJECT_ID, WPD_OBJECT_CONTENT_TYPE,
    WPD_OBJECT_DATE_MODIFIED, WPD_OBJECT_NAME, WPD_OBJECT_ORIGINAL_FILE_NAME, WPD_OBJECT_SIZE,
    WPD_RESOURCE_DEFAULT,
};
use windows::Win32::System::Com::{
    CoCreateInstance, CoInitializeEx, CoTaskMemFree, CoUninitialize, IStream, CLSCTX_INPROC_SERVER,
    COINIT_MULTITHREADED, STGM_READ,
};

#[derive(Debug, Clone)]
pub struct MtpDeviceInfo {
    pub device_id: String,
    pub friendly_name: String,
}

// Serialize all WPD COM sessions so Windows doesn't hit "Device is busy" across UI & worker threads.
static MTP_SESSION_LOCK: Mutex<()> = Mutex::new(());

struct ComGuard;
impl ComGuard {
    fn init() -> Self {
        unsafe {
            let _ = CoInitializeEx(None, COINIT_MULTITHREADED);
        }
        Self
    }
}
impl Drop for ComGuard {
    fn drop(&mut self) {
        unsafe {
            CoUninitialize();
        }
    }
}

fn to_wide_null(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

fn pwstr_to_string(p: PWSTR) -> String {
    if p.is_null() {
        return String::new();
    }
    unsafe { p.to_string().unwrap_or_default() }
}

fn create_client_info() -> Result<IPortableDeviceValues> {
    unsafe {
        let info: IPortableDeviceValues =
            CoCreateInstance(&PortableDeviceValues, None, CLSCTX_INPROC_SERVER)?;
        let name = to_wide_null("FastSafeCopy");
        let _ = info.SetStringValue(&WPD_CLIENT_NAME, PCWSTR(name.as_ptr()));
        let _ = info.SetUnsignedIntegerValue(&WPD_CLIENT_MAJOR_VERSION, 1);
        let _ = info.SetUnsignedIntegerValue(&WPD_CLIENT_MINOR_VERSION, 0);
        let _ = info.SetUnsignedIntegerValue(&WPD_CLIENT_REVISION, 1);
        // SECURITY_IMPERSONATION = 2 << 16
        let _ = info.SetUnsignedIntegerValue(&WPD_CLIENT_SECURITY_QUALITY_OF_SERVICE, 0x0002_0000);
        Ok(info)
    }
}

fn open_mtp_device(device_id: &str) -> Result<IPortableDevice> {
    unsafe {
        let device: IPortableDevice =
            CoCreateInstance(&PortableDeviceFTM, None, CLSCTX_INPROC_SERVER)?;
        let client_info = create_client_info()?;
        let dev_w = to_wide_null(device_id);
        device
            .Open(PCWSTR(dev_w.as_ptr()), &client_info)
            .with_context(|| format!("Не удалось открыть MTP-устройство {device_id}"))?;
        Ok(device)
    }
}

pub fn list_mtp_devices() -> Vec<MtpDeviceInfo> {
    let Ok(_lock) = MTP_SESSION_LOCK.try_lock() else {
        return Vec::new();
    };
    let _com = ComGuard::init();
    unsafe {
        let Ok(mgr) =
            CoCreateInstance::<_, IPortableDeviceManager>(&PortableDeviceManager, None, CLSCTX_INPROC_SERVER)
        else {
            return Vec::new();
        };
        let _ = mgr.RefreshDeviceList();

        let mut count = 0u32;
        if mgr.GetDevices(std::ptr::null_mut(), &mut count).is_err() || count == 0 {
            return Vec::new();
        }

        let mut raw_ids = vec![PWSTR::null(); count as usize];
        if mgr.GetDevices(raw_ids.as_mut_ptr(), &mut count).is_err() {
            return Vec::new();
        }

        let mut devices = Vec::new();
        for &raw_id in raw_ids.iter().take(count as usize) {
            if raw_id.is_null() {
                continue;
            }
            let device_id = pwstr_to_string(raw_id);
            let mut friendly_name = String::new();
            let mut name_len = 0u32;
            let _ = mgr.GetDeviceFriendlyName(raw_id, PWSTR::null(), &mut name_len);
            if name_len > 0 {
                let mut buf = vec![0u16; name_len as usize];
                if mgr
                    .GetDeviceFriendlyName(raw_id, PWSTR(buf.as_mut_ptr()), &mut name_len)
                    .is_ok()
                {
                    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
                    friendly_name = String::from_utf16_lossy(&buf[..end]);
                }
            }
            CoTaskMemFree(Some(raw_id.0 as *const _));

            if friendly_name.trim().is_empty() {
                friendly_name = "Смартфон MTP".to_string();
            }
            devices.push(MtpDeviceInfo {
                device_id,
                friendly_name,
            });
        }
        devices
    }
}

pub fn list_mtp_children(device_id: &str, parent_object_id: Option<&str>) -> Result<Vec<PhoneEntry>> {
    let _lock = MTP_SESSION_LOCK.lock().unwrap();
    let _com = ComGuard::init();
    let device = open_mtp_device(device_id)?;
    let content = unsafe { device.Content()? };
    let parent = parent_object_id.unwrap_or("DEVICE");
    list_children_with_content(&content, parent)
}

fn list_children_with_content(
    content: &IPortableDeviceContent,
    parent_id: &str,
) -> Result<Vec<PhoneEntry>> {
    unsafe {
        let props = content.Properties()?;
        let keys: IPortableDeviceKeyCollection =
            CoCreateInstance(&PortableDeviceKeyCollection, None, CLSCTX_INPROC_SERVER)?;
        keys.Add(&WPD_OBJECT_NAME)?;
        keys.Add(&WPD_OBJECT_ORIGINAL_FILE_NAME)?;
        keys.Add(&WPD_OBJECT_CONTENT_TYPE)?;
        keys.Add(&WPD_OBJECT_SIZE)?;
        keys.Add(&WPD_OBJECT_DATE_MODIFIED)?;

        let parent_w = to_wide_null(parent_id);
        let parent_pcw = if parent_id == "DEVICE" {
            WPD_DEVICE_OBJECT_ID
        } else {
            PCWSTR(parent_w.as_ptr())
        };

        let enumerator = content.EnumObjects(0, parent_pcw, None)?;
        let mut entries = Vec::new();
        let mut batch = [PWSTR::null(); 32];

        loop {
            let mut fetched = 0u32;
            let hr = enumerator.Next(&mut batch, &mut fetched);
            if fetched == 0 {
                break;
            }
            for &obj_pw in batch.iter().take(fetched as usize) {
                if obj_pw.is_null() {
                    continue;
                }
                let obj_id = pwstr_to_string(obj_pw);
                if let Ok(vals) = props.GetValues(obj_pw, &keys) {
                    let orig_name = vals
                        .GetStringValue(&WPD_OBJECT_ORIGINAL_FILE_NAME)
                        .map(|p| {
                            let s = pwstr_to_string(p);
                            CoTaskMemFree(Some(p.0 as *const _));
                            s
                        })
                        .unwrap_or_default();
                    let obj_name = vals
                        .GetStringValue(&WPD_OBJECT_NAME)
                        .map(|p| {
                            let s = pwstr_to_string(p);
                            CoTaskMemFree(Some(p.0 as *const _));
                            s
                        })
                        .unwrap_or_default();
                    let name = if !orig_name.trim().is_empty() {
                        orig_name
                    } else if !obj_name.trim().is_empty() {
                        obj_name
                    } else {
                        obj_id.clone()
                    };

                    let content_type = vals.GetGuidValue(&WPD_OBJECT_CONTENT_TYPE).unwrap_or_default();
                    let is_dir = content_type == WPD_CONTENT_TYPE_FOLDER
                        || content_type == WPD_CONTENT_TYPE_FUNCTIONAL_OBJECT;
                    let size = vals.GetUnsignedLargeIntegerValue(&WPD_OBJECT_SIZE).unwrap_or(0);
                    let modified = vals
                        .GetStringValue(&WPD_OBJECT_DATE_MODIFIED)
                        .map(|p| {
                            let s = pwstr_to_string(p);
                            CoTaskMemFree(Some(p.0 as *const _));
                            s
                        })
                        .unwrap_or_default();

                    entries.push(PhoneEntry {
                        name,
                        path_or_id: obj_id,
                        is_dir,
                        size,
                        modified,
                    });
                }
                CoTaskMemFree(Some(obj_pw.0 as *const _));
            }
            if hr.0 != 0 {
                break;
            }
        }

        entries.sort_by(|a, b| {
            b.is_dir
                .cmp(&a.is_dir)
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
        });
        Ok(entries)
    }
}

#[derive(Debug, Clone)]
struct PlannedMtpFile {
    object_id: String,
    rel_path: String,
    path_hint: String,
    file_name: String,
    expected_size: u64,
}

fn enumerate_mtp_tree(
    content: &IPortableDeviceContent,
    items: &[MtpSourceItem],
) -> Result<Vec<PlannedMtpFile>> {
    let mut files = Vec::new();
    let mut queue = VecDeque::new();
    for item in items {
        let base_hint = if item.parent_hint.is_empty() {
            item.name.clone()
        } else {
            format!("{}/{}", item.parent_hint.trim_end_matches('/'), item.name)
        };
        if item.is_dir {
            queue.push_back((item.object_id.clone(), item.name.clone(), base_hint));
        } else {
            files.push(PlannedMtpFile {
                object_id: item.object_id.clone(),
                rel_path: item.name.clone(),
                path_hint: base_hint,
                file_name: item.name.clone(),
                expected_size: item.size,
            });
        }
    }

    while let Some((dir_id, rel_prefix, hint_prefix)) = queue.pop_front() {
        let children = list_children_with_content(content, &dir_id)?;
        for child in children {
            let rel = if rel_prefix.is_empty() {
                child.name.clone()
            } else {
                format!("{rel_prefix}/{}", child.name)
            };
            let hint = if hint_prefix.is_empty() {
                child.name.clone()
            } else {
                format!("{hint_prefix}/{}", child.name)
            };
            if child.is_dir {
                queue.push_back((child.path_or_id, rel, hint));
            } else {
                files.push(PlannedMtpFile {
                    object_id: child.path_or_id,
                    rel_path: rel,
                    path_hint: hint,
                    file_name: child.name,
                    expected_size: child.size,
                });
            }
        }
    }
    Ok(files)
}

fn resolve_mtp_dest(dest_dir: &Path, rel_path: &str, policy: ConflictPolicy) -> (PathBuf, bool) {
    let mut rel_buf = PathBuf::new();
    for part in rel_path.split('/').filter(|s| !s.is_empty() && *s != "." && *s != "..") {
        let sanitized: String = part
            .chars()
            .map(|c| if matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') { '_' } else { c })
            .collect();
        rel_buf.push(sanitized);
    }
    let target = dest_dir.join(rel_buf);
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

fn delete_mtp_object(content: &IPortableDeviceContent, object_id: &str) -> Result<()> {
    unsafe {
        let list: IPortableDevicePropVariantCollection = CoCreateInstance(
            &PortableDevicePropVariantCollection,
            None,
            CLSCTX_INPROC_SERVER,
        )?;
        let pv = PROPVARIANT::from(object_id);
        list.Add(&pv)?;
        let mut results = None;
        content.Delete(PORTABLE_DEVICE_DELETE_NO_RECURSION.0 as u32, &list, &mut results)?;
    }
    Ok(())
}

pub fn transfer_mtp_to_pc(
    device_id: &str,
    items: &[MtpSourceItem],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    transfer_mtp_to_pc_filtered(
        device_id,
        items,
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

pub fn transfer_mtp_to_pc_filtered(
    device_id: &str,
    items: &[MtpSourceItem],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    category_filter: CategoryFilter,
    auto_split_categories: bool,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let _lock = MTP_SESSION_LOCK.lock().unwrap();
    let _com = ComGuard::init();
    (hooks.on_phase)(JobPhase::Preparing);

    if !dest_dir.exists() {
        fs::create_dir_all(dest_dir)?;
    }

    let mut _device = open_mtp_device(device_id)?;
    let mut content = unsafe { _device.Content()? };
    let raw_planned = enumerate_mtp_tree(&content, items)?;
    let mut planned = Vec::new();
    let mut claimed_split = std::collections::HashSet::new();
    for mut pf in raw_planned {
        let cat = classify_path(&pf.path_hint, &pf.file_name);
        if !category_filter.matches(cat) {
            continue;
        }
        if auto_split_categories {
            pf.rel_path = resolve_split_rel_path(cat, &pf.file_name, &mut claimed_split);
        }
        planned.push(pf);
    }

    counters.total_files.store(planned.len() as u64, Ordering::Relaxed);
    counters
        .total_bytes
        .store(planned.iter().map(|p| p.expected_size).sum(), Ordering::Relaxed);

    (hooks.on_phase)(JobPhase::Transferring);
    let mut had_errors = false;

    for pf in &planned {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(&pf.rel_path);
        let (target_dest, overwrite) = resolve_mtp_dest(dest_dir, &pf.rel_path, conflict_policy);
        if let Some(p) = target_dest.parent() {
            fs::create_dir_all(p)?;
        }
        let part_path = part_path_for(&target_dest);

        let mut ok = false;
        let mut last_err = None;
        for attempt in 0..4 {
            if counters.cancelled.load(Ordering::Relaxed) {
                let _ = fs::remove_file(&part_path);
                break;
            }
            match download_one_mtp_object(
                &content,
                &pf.object_id,
                pf.expected_size,
                &part_path,
                &target_dest,
                overwrite,
                profile,
                counters,
                hooks,
            ) {
                Ok(()) => {
                    ok = true;
                    break;
                }
                Err(e) => {
                    let _ = fs::remove_file(&part_path);
                    last_err = Some(e);
                    if attempt < 3 {
                        std::thread::sleep(std::time::Duration::from_millis(1200));
                        if let Ok(reopened) = open_mtp_device(device_id) {
                            if let Ok(new_content) = unsafe { reopened.Content() } {
                                _device = reopened;
                                content = new_content;
                            }
                        }
                    }
                }
            }
        }

        if ok {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            if op == TransferOp::Move {
                if let Err(e) = delete_mtp_object(&content, &pf.object_id) {
                    had_errors = true;
                    (hooks.on_error)(&format!(
                        "{}: файл скопирован и проверен, но не удалён на телефоне: {e:#}",
                        pf.rel_path
                    ));
                }
            }
        } else if !counters.cancelled.load(Ordering::Relaxed) {
            had_errors = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            let err_msg = last_err
                .map(|e| format!("{e:#}"))
                .unwrap_or_else(|| "Сбой MTP".to_string());
            (hooks.on_error)(&format!("{}: {err_msg}", pf.rel_path));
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

fn download_one_mtp_object(
    content: &IPortableDeviceContent,
    object_id: &str,
    expected_size: u64,
    part_path: &Path,
    target_dest: &Path,
    overwrite: bool,
    profile: IntegrityProfile,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    let resources = unsafe { content.Transfer()? };
    let obj_w = to_wide_null(object_id);
    let mut optimal_buf = 0u32;
    let mut stream_opt: Option<IStream> = None;

    unsafe {
        resources
            .GetStream(
                PCWSTR(obj_w.as_ptr()),
                &WPD_RESOURCE_DEFAULT,
                STGM_READ.0,
                &mut optimal_buf,
                &mut stream_opt,
            )
            .with_context(|| format!("Не удалось открыть MTP-поток для {object_id}"))?;
    }

    let stream = stream_opt.ok_or_else(|| anyhow!("Пустой IStream от MTP устройства"))?;
    let buf_size = (optimal_buf as usize).clamp(256 * 1024, 4 * 1024 * 1024);
    let mut buf = vec![0u8; buf_size];

    let mut dst_file = create_preallocated_part(part_path, expected_size)?;
    let mut hasher = blake3::Hasher::new();
    let mut total_written = 0u64;

    loop {
        if !wait_if_paused(counters) {
            drop(dst_file);
            let _ = fs::remove_file(part_path);
            bail!("Отменено");
        }
        let mut read_bytes = 0u32;
        let hr = unsafe {
            stream.Read(
                buf.as_mut_ptr() as *mut _,
                buf.len() as u32,
                Some(&mut read_bytes),
            )
        };
        if hr.is_err() {
            drop(dst_file);
            let _ = fs::remove_file(part_path);
            bail!("Обрыв чтения потока MTP (HRESULT {:?})", hr);
        }
        if read_bytes == 0 {
            break;
        }
        let slice = &buf[..read_bytes as usize];
        if !matches!(profile, IntegrityProfile::FastStream) {
            hasher.update(slice);
        }
        dst_file.write_all(slice)?;
        total_written += read_bytes as u64;
        counters
            .done_bytes
            .fetch_add(read_bytes as u64, Ordering::Relaxed);
    }

    flush_and_close(dst_file)?;

    let verify_expected_size = if expected_size > 0 {
        if total_written != expected_size {
            let _ = fs::remove_file(part_path);
            bail!(
                "Обрыв MTP передачи: ожидалось {expected_size} Б, получено {total_written} Б"
            );
        }
        expected_size
    } else {
        total_written
    };

    (hooks.on_phase)(JobPhase::Verifying);
    let expected_hash = if matches!(profile, IntegrityProfile::FastStream) {
        None
    } else {
        Some(hasher.finalize())
    };

    verify_and_commit_part(
        part_path,
        target_dest,
        verify_expected_size,
        expected_hash,
        profile,
        None,
        overwrite,
        Some(&counters.cancelled),
        None,
    )?;

    Ok(())
}
