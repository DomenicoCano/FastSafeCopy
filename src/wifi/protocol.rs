use crate::engine::classifier::{classify_path, resolve_split_rel_path, CategoryFilter};
use crate::engine::disk_transfer::TransferRuntimeHooks;
use crate::engine::integrity::{
    compute_file_sha256_hex, create_preallocated_part, flush_and_close, part_path_for,
    verify_and_commit_part,
};
use crate::phone::PhoneEntry;
use crate::types::{
    wait_if_paused, ConflictPolicy, IntegrityProfile, JobLiveCounters, JobPhase, SharedCounters,
    TransferOp,
};
use crate::wifi::WifiHubState;
use anyhow::{anyhow, bail, Context, Result};
use rayon::prelude::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use socket2::SockRef;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

const SMALL_WIFI_THRESHOLD: u64 = 2 * 1024 * 1024;

pub fn configure_tcp_stream(stream: &TcpStream) {
    let sock_ref = SockRef::from(stream);
    let _ = sock_ref.set_nodelay(true);
    let _ = sock_ref.set_recv_buffer_size(4 * 1024 * 1024);
    let _ = sock_ref.set_send_buffer_size(4 * 1024 * 1024);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(45)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(45)));
}

pub fn read_json_line<R: BufRead>(reader: &mut R) -> Result<Option<Value>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let val: Value = serde_json::from_str(trimmed)
        .with_context(|| format!("Некорректный JSON заголовок FSCT: {trimmed}"))?;
    Ok(Some(val))
}

pub fn write_json_line<W: Write>(writer: &mut W, val: &Value) -> Result<()> {
    let s = val.to_string();
    writer.write_all(s.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

pub fn sanitize_rel_path(dest_dir: &Path, rel_path: &str) -> PathBuf {
    let mut rel_clean = PathBuf::new();
    for seg in rel_path.split(['/', '\\']) {
        if seg.is_empty() || seg == "." || seg == ".." {
            continue;
        }
        let clean_seg: String = seg
            .chars()
            .map(|c| {
                if matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') {
                    '_'
                } else {
                    c
                }
            })
            .collect();
        rel_clean.push(clean_seg);
    }
    if rel_clean.as_os_str().is_empty() {
        rel_clean.push("received_file.bin");
    }
    dest_dir.join(rel_clean)
}

pub fn spawn_fsct_server(hub: Arc<WifiHubState>, port: u16) {
    std::thread::spawn(move || {
        let Ok(listener) = TcpListener::bind(("0.0.0.0", port)) else {
            return;
        };
        serve_fsct_listener(hub, listener);
    });
}

pub fn serve_fsct_listener(hub: Arc<WifiHubState>, listener: TcpListener) {
    let batch_counters: Arc<Mutex<std::collections::HashMap<String, SharedCounters>>> =
        Arc::new(Mutex::new(std::collections::HashMap::new()));

    for stream in listener.incoming().flatten() {
        let hub_c = Arc::clone(&hub);
        let batches_c = Arc::clone(&batch_counters);
        std::thread::spawn(move || {
            let _ = handle_fsct_client(hub_c, batches_c, stream);
        });
    }
}

fn handle_fsct_client(
    hub: Arc<WifiHubState>,
    batches: Arc<Mutex<std::collections::HashMap<String, SharedCounters>>>,
    stream: TcpStream,
) -> Result<()> {
    configure_tcp_stream(&stream);
    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_default();
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::with_capacity(256 * 1024, stream);

    while let Some(req) = read_json_line(&mut reader)? {
        let token = req.get("token").and_then(|v| v.as_str()).unwrap_or("");
        if !hub.session_token.is_empty() && token != hub.session_token {
            let _ = write_json_line(&mut writer, &json!({"ok": false, "error": "Неверный токен сессии"}));
            continue;
        }
        let cmd = req.get("cmd").and_then(|v| v.as_str()).unwrap_or("");
        match cmd {
            "REGISTER_PHONE" => {
                let dev_id = req
                    .get("device_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("android")
                    .to_string();
                let model = req
                    .get("model")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Android")
                    .to_string();
                let agent_port = req
                    .get("agent_port")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(8790) as u16;
                hub.upsert_phone(dev_id, model, peer_ip.clone(), agent_port);
                let dest = hub.active_dest_dir.lock().unwrap().to_string_lossy().to_string();
                write_json_line(
                    &mut writer,
                    &json!({"ok": true, "pc_name": hub.pc_name, "dest_dir": dest}),
                )?;
            }
            "BATCH_BEGIN" => {
                let batch_id = req
                    .get("batch_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("wifi_batch")
                    .to_string();
                let title = req
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Wi-Fi передача")
                    .to_string();
                let op = if req.get("op").and_then(|v| v.as_str()) == Some("Move") {
                    TransferOp::Move
                } else {
                    TransferOp::Copy
                };
                let total_files = req.get("total_files").and_then(|v| v.as_u64()).unwrap_or(0);
                let total_bytes = req.get("total_bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                let profile = *hub.active_profile.lock().unwrap();

                let counters = Arc::new(JobLiveCounters::default());
                counters.total_files.store(total_files, Ordering::Relaxed);
                counters.total_bytes.store(total_bytes, Ordering::Relaxed);
                batches.lock().unwrap().insert(batch_id.clone(), Arc::clone(&counters));
                hub.scheduler
                    .register_external_job(batch_id, title, op, profile, counters);
                write_json_line(&mut writer, &json!({"ok": true}))?;
            }
            "BATCH_END" => {
                let batch_id = req
                    .get("batch_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let cancelled = req.get("cancelled").and_then(|v| v.as_bool()).unwrap_or(false);
                batches.lock().unwrap().remove(&batch_id);
                hub.scheduler.finish_external_job(&batch_id, cancelled);
                write_json_line(&mut writer, &json!({"ok": true}))?;
            }
            "PUSH_FILE" => {
                let batch_id = req
                    .get("batch_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let rel_path = req
                    .get("rel_path")
                    .and_then(|v| v.as_str())
                    .unwrap_or("file.bin");
                let size = req.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
                let mtime_ms = req.get("mtime_ms").and_then(|v| v.as_u64()).unwrap_or(0);
                let auto_split = req
                    .get("auto_split")
                    .and_then(|v| v.as_bool())
                    .unwrap_or_else(|| *hub.active_auto_split.lock().unwrap());

                let dest_dir = hub.active_dest_dir.lock().unwrap().clone();
                let profile = *hub.active_profile.lock().unwrap();
                let mut target_dest = if auto_split {
                    let fname = Path::new(rel_path)
                        .file_name()
                        .map(|n| n.to_string_lossy().to_string())
                        .unwrap_or_else(|| rel_path.to_string());
                    let cat = classify_path(rel_path, &fname);
                    let mut dummy = HashSet::new();
                    let split_rel = resolve_split_rel_path(cat, &fname, &mut dummy);
                    sanitize_rel_path(&dest_dir, &split_rel)
                } else {
                    sanitize_rel_path(&dest_dir, rel_path)
                };
                if auto_split && target_dest.exists() {
                    if let Ok(m) = fs::metadata(&target_dest) {
                        if m.len() != size {
                            let parent = target_dest.parent().unwrap_or(&dest_dir);
                            let stem = target_dest
                                .file_stem()
                                .and_then(|s| s.to_str())
                                .unwrap_or("file");
                            let ext = target_dest.extension().and_then(|e| e.to_str());
                            for idx in 1..10_000 {
                                let name = match ext {
                                    Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
                                    _ => format!("{stem} ({idx})"),
                                };
                                let cand = parent.join(name);
                                if !cand.exists() {
                                    target_dest = cand;
                                    break;
                                }
                            }
                        }
                    }
                }
                if let Some(parent) = target_dest.parent() {
                    fs::create_dir_all(parent)?;
                }
                let part_path = part_path_for(&target_dest);
                let batch_ctr = batches.lock().unwrap().get(&batch_id).cloned();

                if !batch_id.is_empty() {
                    hub.scheduler
                        .update_external_file(&batch_id, JobPhase::Transferring, rel_path);
                }

                write_json_line(&mut writer, &json!({"ok": true, "action": "SEND"}))?;

                let mut dst_file = create_preallocated_part(&part_path, size)?;
                let mut sha = Sha256::new();
                let mut b3 = blake3::Hasher::new();
                let mut buf = vec![0u8; 256 * 1024];
                let mut remaining = size;
                let mut written = 0u64;

                while remaining > 0 {
                    let to_read = (buf.len() as u64).min(remaining) as usize;
                    let n = reader.read(&mut buf[..to_read])?;
                    if n == 0 {
                        break;
                    }
                    sha.update(&buf[..n]);
                    b3.update(&buf[..n]);
                    dst_file.write_all(&buf[..n])?;
                    written += n as u64;
                    remaining -= n as u64;
                    if let Some(ref c) = batch_ctr {
                        c.done_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    }
                }

                if let Err(e) = flush_and_close(dst_file) {
                    let _ = fs::remove_file(&part_path);
                    let msg = format!("{e:#}");
                    if !batch_id.is_empty() {
                        hub.scheduler.push_external_error(&batch_id, &msg);
                    }
                    write_json_line(&mut writer, &json!({"ok": false, "error": msg}))?;
                    continue;
                }

                let trailer = read_json_line(&mut reader)?;
                let phone_sha = trailer
                    .as_ref()
                    .and_then(|t| t.get("sha256"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let pc_sha = hex::encode(sha.finalize());

                if written != size || (!phone_sha.is_empty() && phone_sha != pc_sha) {
                    let _ = fs::remove_file(&part_path);
                    let msg = format!(
                        "Повреждение по Wi-Fi для {rel_path}: размер {written}/{size}, SHA-256 телефон={phone_sha} != ПК={pc_sha}"
                    );
                    if let Some(ref c) = batch_ctr {
                        c.failed_files.fetch_add(1, Ordering::Relaxed);
                    }
                    if !batch_id.is_empty() {
                        hub.scheduler.push_external_error(&batch_id, &msg);
                    }
                    write_json_line(&mut writer, &json!({"ok": false, "error": msg}))?;
                    continue;
                }

                let mtime = if mtime_ms > 0 {
                    Some(UNIX_EPOCH + Duration::from_millis(mtime_ms))
                } else {
                    None
                };

                if !batch_id.is_empty() {
                    hub.scheduler
                        .update_external_file(&batch_id, JobPhase::Verifying, rel_path);
                }

                match verify_and_commit_part(
                    &part_path,
                    &target_dest,
                    size,
                    Some(b3.finalize()),
                    profile,
                    mtime,
                    true,
                    None,
                    None,
                ) {
                    Ok(b3_hash) => {
                        if let Some(ref c) = batch_ctr {
                            c.done_files.fetch_add(1, Ordering::Relaxed);
                            c.verified_files.fetch_add(1, Ordering::Relaxed);
                        }
                        write_json_line(
                            &mut writer,
                            &json!({
                                "ok": true,
                                "status": "COMMIT_VERIFIED_OK",
                                "sha256": pc_sha,
                                "blake3": b3_hash.to_hex().to_string(),
                            }),
                        )?;
                    }
                    Err(e) => {
                        let msg = format!("{e:#}");
                        if let Some(ref c) = batch_ctr {
                            c.failed_files.fetch_add(1, Ordering::Relaxed);
                        }
                        if !batch_id.is_empty() {
                            hub.scheduler.push_external_error(&batch_id, &msg);
                        }
                        write_json_line(&mut writer, &json!({"ok": false, "error": msg}))?;
                    }
                }
            }
            _ => {
                write_json_line(
                    &mut writer,
                    &json!({"ok": false, "error": format!("Неизвестная команда {cmd}")}),
                )?;
            }
        }
    }
    Ok(())
}

// ---------- PC-Initiated Client to Phone Agent (port 8790) ----------

fn connect_phone_agent(ip: &str, port: u16) -> Result<(BufReader<TcpStream>, TcpStream)> {
    let stream = TcpStream::connect((ip, port))
        .with_context(|| format!("Не удалось подключиться к смартфону {ip}:{port}"))?;
    configure_tcp_stream(&stream);
    let writer = stream.try_clone()?;
    let reader = BufReader::with_capacity(256 * 1024, stream);
    Ok((reader, writer))
}

pub fn wifi_list_dir(ip: &str, port: u16, remote_dir: &str) -> Result<Vec<PhoneEntry>> {
    let (mut reader, mut writer) = connect_phone_agent(ip, port)?;
    write_json_line(
        &mut writer,
        &json!({"cmd": "LIST_DIR", "path": remote_dir}),
    )?;
    let resp = read_json_line(&mut reader)?
        .ok_or_else(|| anyhow!("Пустой ответ от смартфона"))?;
    if !resp.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        let err = resp.get("error").and_then(|v| v.as_str()).unwrap_or("Ошибка LIST_DIR");
        bail!("{err}");
    }
    let mut entries = Vec::new();
    if let Some(arr) = resp.get("entries").and_then(|v| v.as_array()) {
        for item in arr {
            entries.push(PhoneEntry {
                name: item.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                path_or_id: item.get("path").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                is_dir: item.get("is_dir").and_then(|v| v.as_bool()).unwrap_or(false),
                size: item.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                modified: String::new(),
            });
        }
    }
    Ok(entries)
}

#[derive(Debug, Clone)]
struct WalkedPhoneFile {
    remote_path: String,
    rel_path: String,
    size: u64,
    mtime_ms: u64,
}

fn walk_phone_tree(ip: &str, port: u16, roots: &[String]) -> Result<Vec<WalkedPhoneFile>> {
    let (mut reader, mut writer) = connect_phone_agent(ip, port)?;
    write_json_line(&mut writer, &json!({"cmd": "WALK_TREE", "roots": roots}))?;
    let resp = read_json_line(&mut reader)?
        .ok_or_else(|| anyhow!("Пустой ответ WALK_TREE"))?;
    if !resp.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        bail!(
            "{}",
            resp.get("error").and_then(|v| v.as_str()).unwrap_or("Ошибка WALK_TREE")
        );
    }
    let mut out = Vec::new();
    if let Some(arr) = resp.get("files").and_then(|v| v.as_array()) {
        for f in arr {
            out.push(WalkedPhoneFile {
                remote_path: f.get("path").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                rel_path: f.get("rel_path").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                size: f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                mtime_ms: f.get("mtime_ms").and_then(|v| v.as_u64()).unwrap_or(0),
            });
        }
    }
    Ok(out)
}

pub fn pick_existing_wifi_dir(ip: &str, port: u16, candidates: &[&str]) -> String {
    for cand in candidates {
        if wifi_list_dir(ip, port, cand).is_ok() {
            return (*cand).to_string();
        }
    }
    candidates.last().copied().unwrap_or("/sdcard").to_string()
}

pub fn transfer_wifi_phone_to_pc(
    ip: &str,
    port: u16,
    remote_roots: &[String],
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    transfer_wifi_phone_to_pc_filtered(
        ip,
        port,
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

pub fn transfer_wifi_phone_to_pc_filtered(
    ip: &str,
    port: u16,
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
    (hooks.on_phase)(JobPhase::Preparing);
    if !dest_dir.exists() {
        fs::create_dir_all(dest_dir)?;
    }

    let raw_files = walk_phone_tree(ip, port, remote_roots)?;
    let mut files = Vec::new();
    let mut claimed_split = HashSet::new();
    for mut wf in raw_files {
        let fname = Path::new(&wf.remote_path)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| wf.rel_path.clone());
        let cat = classify_path(&wf.remote_path, &fname);
        if !category_filter.matches(cat) {
            continue;
        }
        if auto_split_categories {
            wf.rel_path = resolve_split_rel_path(cat, &fname, &mut claimed_split);
        }
        files.push(wf);
    }

    counters.total_files.store(files.len() as u64, Ordering::Relaxed);
    counters
        .total_bytes
        .store(files.iter().map(|f| f.size).sum(), Ordering::Relaxed);

    // Pre-create destination subdirectories
    let mut dirs = HashSet::new();
    for f in &files {
        let t = sanitize_rel_path(dest_dir, &f.rel_path);
        if let Some(p) = t.parent() {
            dirs.insert(p.to_path_buf());
        }
    }
    for d in dirs {
        let _ = fs::create_dir_all(d);
    }

    let mut small = Vec::new();
    let mut large = Vec::new();
    for f in files {
        if f.size < SMALL_WIFI_THRESHOLD {
            small.push(f);
        } else {
            large.push(f);
        }
    }

    (hooks.on_phase)(JobPhase::Transferring);
    let had_errors = Mutex::new(false);

    // 1. Small files pulled over 4 parallel TCP streams
    if !small.is_empty() && !counters.cancelled.load(Ordering::Relaxed) {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .stack_size(4 * 1024 * 1024)
            .build()?;
        pool.install(|| {
            small.par_iter().for_each(|wf| {
                if !wait_if_paused(counters) {
                    return;
                }
                (hooks.on_current_file)(&wf.rel_path);
                if let Err(e) = pull_one_wifi_file(
                    ip,
                    port,
                    wf,
                    dest_dir,
                    op,
                    profile,
                    conflict_policy,
                    counters,
                ) {
                    *had_errors.lock().unwrap() = true;
                    counters.failed_files.fetch_add(1, Ordering::Relaxed);
                    (hooks.on_error)(&format!("{}: {e:#}", wf.rel_path));
                }
            });
        });
    }

    // 2. Large files pulled sequentially with large buffer
    for wf in &large {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(&wf.rel_path);
        if let Err(e) = pull_one_wifi_file(
            ip,
            port,
            wf,
            dest_dir,
            op,
            profile,
            conflict_policy,
            counters,
        ) {
            *had_errors.lock().unwrap() = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            (hooks.on_error)(&format!("{}: {e:#}", wf.rel_path));
        }
    }

    if counters.cancelled.load(Ordering::Relaxed) {
        (hooks.on_phase)(JobPhase::Cancelled);
    } else if *had_errors.lock().unwrap() {
        (hooks.on_phase)(JobPhase::CompletedWithErrors);
    } else {
        (hooks.on_phase)(JobPhase::Completed);
    }
    Ok(())
}

fn pull_one_wifi_file(
    ip: &str,
    port: u16,
    wf: &WalkedPhoneFile,
    dest_dir: &Path,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    counters: &SharedCounters,
) -> Result<()> {
    let base_target = sanitize_rel_path(dest_dir, &wf.rel_path);
    let (target_dest, overwrite) = if !base_target.exists() {
        (base_target, false)
    } else if matches!(conflict_policy, ConflictPolicy::SafeOverwrite) {
        (base_target, true)
    } else {
        let parent = base_target.parent().unwrap_or(dest_dir);
        let stem = base_target.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
        let ext = base_target.extension().and_then(|e| e.to_str());
        let mut chosen = base_target.clone();
        for idx in 1..10_000 {
            let name = match ext {
                Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
                _ => format!("{stem} ({idx})"),
            };
            let cand = parent.join(name);
            if !cand.exists() {
                chosen = cand;
                break;
            }
        }
        (chosen, false)
    };

    let part_path = part_path_for(&target_dest);
    let (mut reader, mut writer) = connect_phone_agent(ip, port)?;
    write_json_line(
        &mut writer,
        &json!({"cmd": "PULL_FILE", "path": wf.remote_path}),
    )?;

    let hdr = read_json_line(&mut reader)?
        .ok_or_else(|| anyhow!("Нет ответа PULL_FILE"))?;
    if !hdr.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
        bail!(
            "{}",
            hdr.get("error").and_then(|v| v.as_str()).unwrap_or("Ошибка PULL_FILE")
        );
    }
    let expected_size = hdr.get("size").and_then(|v| v.as_u64()).unwrap_or(wf.size);
    let mtime_ms = hdr.get("mtime_ms").and_then(|v| v.as_u64()).unwrap_or(wf.mtime_ms);

    let mut dst_file = create_preallocated_part(&part_path, expected_size)?;
    let mut sha = Sha256::new();
    let mut b3 = blake3::Hasher::new();
    let mut buf = vec![0u8; 512 * 1024];
    let mut rem = expected_size;
    let mut written = 0u64;

    while rem > 0 {
        if !wait_if_paused(counters) {
            drop(dst_file);
            let _ = fs::remove_file(&part_path);
            bail!("Отменено");
        }
        let to_read = (buf.len() as u64).min(rem) as usize;
        let n = reader.read(&mut buf[..to_read])?;
        if n == 0 {
            break;
        }
        sha.update(&buf[..n]);
        b3.update(&buf[..n]);
        dst_file.write_all(&buf[..n])?;
        written += n as u64;
        rem -= n as u64;
        counters.done_bytes.fetch_add(n as u64, Ordering::Relaxed);
    }

    flush_and_close(dst_file)?;

    let trailer = read_json_line(&mut reader)?;
    let phone_sha = trailer
        .as_ref()
        .and_then(|t| t.get("sha256"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let pc_sha = hex::encode(sha.finalize());

    if written != expected_size || (!phone_sha.is_empty() && phone_sha != pc_sha) {
        let _ = fs::remove_file(&part_path);
        bail!(
            "Нарушение целостности по Wi-Fi (телефон SHA={phone_sha}, ПК SHA={pc_sha}, байт {written}/{expected_size})"
        );
    }

    let mtime = if mtime_ms > 0 {
        Some(UNIX_EPOCH + Duration::from_millis(mtime_ms))
    } else {
        None
    };

    verify_and_commit_part(
        &part_path,
        &target_dest,
        expected_size,
        Some(b3.finalize()),
        profile,
        mtime,
        overwrite,
        Some(&counters.cancelled),
        None,
    )?;

    counters.done_files.fetch_add(1, Ordering::Relaxed);
    counters.verified_files.fetch_add(1, Ordering::Relaxed);

    if op == TransferOp::Move {
        write_json_line(
            &mut writer,
            &json!({"cmd": "DELETE_FILE", "path": wf.remote_path, "expected_size": expected_size}),
        )?;
        let del_resp = read_json_line(&mut reader)?
            .ok_or_else(|| anyhow!("Нет подтверждения DELETE_FILE"))?;
        if !del_resp.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            bail!(
                "Файл сохранён на ПК и проверен, но не удалён на телефоне: {}",
                del_resp.get("error").and_then(|v| v.as_str()).unwrap_or("")
            );
        }
    }
    Ok(())
}

pub fn transfer_pc_to_wifi_phone(
    sources: &[PathBuf],
    ip: &str,
    port: u16,
    remote_dest_dir: &str,
    op: TransferOp,
    counters: &SharedCounters,
    hooks: &TransferRuntimeHooks,
) -> Result<()> {
    (hooks.on_phase)(JobPhase::Preparing);
    let mut files = Vec::new();
    for src in sources {
        if src.is_file() {
            let meta = fs::metadata(src)?;
            let name = src
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            files.push((src.clone(), name, meta.len(), meta.modified().ok()));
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
                    files.push((entry.path().to_path_buf(), rel_str, meta.len(), meta.modified().ok()));
                }
            }
        }
    }

    counters.total_files.store(files.len() as u64, Ordering::Relaxed);
    counters
        .total_bytes
        .store(files.iter().map(|f| f.2).sum(), Ordering::Relaxed);
    (hooks.on_phase)(JobPhase::Transferring);

    let (mut reader, mut writer) = connect_phone_agent(ip, port)?;
    let mut had_errors = false;

    for (src_path, rel_path, size, mtime) in &files {
        if !wait_if_paused(counters) {
            break;
        }
        (hooks.on_current_file)(rel_path);
        let mtime_ms = mtime
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        write_json_line(
            &mut writer,
            &json!({
                "cmd": "WRITE_FILE",
                "dest_dir": remote_dest_dir,
                "rel_path": rel_path,
                "size": *size,
                "mtime_ms": mtime_ms,
            }),
        )?;
        let ready = read_json_line(&mut reader)?
            .ok_or_else(|| anyhow!("Нет ответа WRITE_FILE"))?;
        if !ready.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            had_errors = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            (hooks.on_error)(&format!("{rel_path}: отказ телефона"));
            continue;
        }

        let (local_sha, _) = compute_file_sha256_hex(src_path)?;
        let mut f = File::open(src_path)?;
        let mut buf = vec![0u8; 512 * 1024];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n])?;
            counters.done_bytes.fetch_add(n as u64, Ordering::Relaxed);
        }
        writer.flush()?;

        write_json_line(&mut writer, &json!({"sha256": local_sha}))?;
        let ack = read_json_line(&mut reader)?
            .ok_or_else(|| anyhow!("Нет квитанции от смартфона"))?;
        if ack.get("ok").and_then(|v| v.as_bool()).unwrap_or(false)
            && ack.get("status").and_then(|v| v.as_str()) == Some("COMMIT_VERIFIED_OK")
            && ack
                .get("sha256")
                .and_then(|v| v.as_str())
                .map(|s| s.eq_ignore_ascii_case(&local_sha))
                .unwrap_or(false)
        {
            counters.done_files.fetch_add(1, Ordering::Relaxed);
            counters.verified_files.fetch_add(1, Ordering::Relaxed);
            if op == TransferOp::Move {
                let _ = fs::remove_file(src_path);
            }
        } else {
            had_errors = true;
            counters.failed_files.fetch_add(1, Ordering::Relaxed);
            let msg = ack
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("Сбой проверки SHA-256 на телефоне");
            (hooks.on_error)(&format!("{rel_path}: {msg}"));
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
