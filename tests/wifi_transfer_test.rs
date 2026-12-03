use fast_safe_copy::engine::integrity::compute_file_blake3;
use fast_safe_copy::engine::scheduler::TransferScheduler;
use fast_safe_copy::types::{
    ConflictPolicy, IntegrityProfile, JobLiveCounters, TransferOp,
};
use fast_safe_copy::wifi::protocol::{
    configure_tcp_stream, read_json_line, serve_fsct_listener, transfer_pc_to_wifi_phone,
    transfer_wifi_phone_to_pc, write_json_line,
};
use fast_safe_copy::wifi::web_portal::serve_web_listener;
use fast_safe_copy::wifi::WifiHubState;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "fsc_wifi_test_{name}_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn pseudo_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push((x >> 24) as u8);
    }
    out
}

fn start_test_fsct_server(dest_dir: PathBuf, src_dir: PathBuf) -> (u16, Arc<WifiHubState>) {
    let sched = TransferScheduler::new_with_journal_dir(dest_dir.join("_journal"));
    let hub = Arc::new(WifiHubState::new(sched, dest_dir, src_dir));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let hub_c = Arc::clone(&hub);
    std::thread::spawn(move || {
        serve_fsct_listener(hub_c, listener);
    });
    (port, hub)
}

#[test]
fn test_wifi_push_batch_small_and_large_verified() {
    let root = TempDirGuard::new("push_batch");
    let dest_dir = root.0.join("pc_dest");
    let src_dir = root.0.join("pc_src");
    fs::create_dir_all(&dest_dir).unwrap();
    fs::create_dir_all(&src_dir).unwrap();

    let (port, hub) = start_test_fsct_server(dest_dir.clone(), src_dir);
    let token = hub.session_token.clone();

    // Push 20 small files + 1 large 4 MB file
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    configure_tcp_stream(&stream);
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    write_json_line(
        &mut writer,
        &json!({
            "cmd": "BATCH_BEGIN",
            "token": token,
            "batch_id": "b1",
            "title": "Test WiFi Push",
            "op": "Copy",
            "total_files": 21,
            "total_bytes": 20 * 16384 + 4 * 1024 * 1024
        }),
    )
    .unwrap();
    let ack = read_json_line(&mut reader).unwrap().unwrap();
    assert!(ack["ok"].as_bool().unwrap());

    let mut expected = Vec::new();
    for i in 0..21 {
        let (rel, payload) = if i < 20 {
            (format!("DCIM/файл_{i:02}.jpg"), pseudo_bytes(i as u64 + 1, 16384))
        } else {
            ("Movies/большое_видео.mp4".to_string(), pseudo_bytes(999, 4 * 1024 * 1024))
        };
        let sha_hex = hex::encode(Sha256::digest(&payload));
        let b3 = blake3::hash(&payload);

        write_json_line(
            &mut writer,
            &json!({
                "cmd": "PUSH_FILE",
                "token": token,
                "batch_id": "b1",
                "rel_path": rel,
                "size": payload.len(),
                "mtime_ms": 1700000000000u64,
            }),
        )
        .unwrap();
        let go = read_json_line(&mut reader).unwrap().unwrap();
        assert!(go["ok"].as_bool().unwrap());

        writer.write_all(&payload).unwrap();
        writer.flush().unwrap();
        write_json_line(&mut writer, &json!({"sha256": sha_hex})).unwrap();

        let commit = read_json_line(&mut reader).unwrap().unwrap();
        assert!(commit["ok"].as_bool().unwrap(), "Commit failed: {commit}");
        assert_eq!(commit["status"].as_str(), Some("COMMIT_VERIFIED_OK"));
        assert_eq!(commit["sha256"].as_str(), Some(sha_hex.as_str()));
        expected.push((rel, b3, payload.len() as u64));
    }

    write_json_line(
        &mut writer,
        &json!({"cmd": "BATCH_END", "token": token, "batch_id": "b1", "cancelled": false}),
    )
    .unwrap();
    let _ = read_json_line(&mut reader).unwrap();

    for (rel, exp_b3, exp_sz) in expected {
        let p = dest_dir.join(rel.replace('/', "\\"));
        assert!(p.exists(), "Missing {}", p.display());
        let (got_b3, got_sz) = compute_file_blake3(&p).unwrap();
        assert_eq!(got_sz, exp_sz);
        assert_eq!(got_b3, exp_b3);
    }
}

#[test]
fn test_wifi_corruption_rejected_and_move_source_preserved() {
    let root = TempDirGuard::new("corrupt_wifi");
    let dest_dir = root.0.join("pc_dest");
    let phone_src = root.0.join("phone_src");
    fs::create_dir_all(&dest_dir).unwrap();
    fs::create_dir_all(&phone_src).unwrap();

    let (port, hub) = start_test_fsct_server(dest_dir.clone(), phone_src.clone());
    let token = hub.session_token.clone();

    let payload = pseudo_bytes(77, 128 * 1024);
    let orig_sha = hex::encode(Sha256::digest(&payload));
    let phone_file = phone_src.join("photo.bin");
    fs::write(&phone_file, &payload).unwrap();

    // Corrupt 1 byte in transit while sending original SHA-256 in trailer
    let mut corrupted = payload.clone();
    corrupted[5000] ^= 0xFF;

    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);

    write_json_line(
        &mut writer,
        &json!({
            "cmd": "PUSH_FILE",
            "token": token,
            "batch_id": "",
            "rel_path": "photo.bin",
            "size": corrupted.len(),
            "mtime_ms": 0,
        }),
    )
    .unwrap();
    assert!(read_json_line(&mut reader).unwrap().unwrap()["ok"].as_bool().unwrap());

    writer.write_all(&corrupted).unwrap();
    writer.flush().unwrap();
    write_json_line(&mut writer, &json!({"sha256": orig_sha})).unwrap();

    let ack = read_json_line(&mut reader).unwrap().unwrap();
    assert!(!ack["ok"].as_bool().unwrap(), "Сервер обязан отклонить битый файл!");
    assert!(!dest_dir.join("photo.bin").exists(), "Битый файл не должен появиться в приёмнике");
    assert!(!dest_dir.join("photo.bin.fscpart").exists(), ".fscpart должен быть удалён");
    assert!(phone_file.exists(), "Исходник не должен удаляться без COMMIT_VERIFIED_OK");
}

#[test]
fn test_wifi_pull_and_write_against_mock_phone_agent() {
    let root = TempDirGuard::new("mock_agent");
    let phone_root = root.0.join("phone_fs");
    let pc_dest = root.0.join("pc_dest");
    let pc_src = root.0.join("pc_src");
    fs::create_dir_all(phone_root.join("Camera")).unwrap();
    fs::create_dir_all(&pc_dest).unwrap();
    fs::create_dir_all(&pc_src).unwrap();

    let cam_data = pseudo_bytes(12, 300_000);
    let cam_b3 = blake3::hash(&cam_data);
    let cam_file = phone_root.join("Camera").join("img_001.jpg");
    fs::write(&cam_file, &cam_data).unwrap();

    let pc_file_data = pseudo_bytes(88, 200_000);
    let pc_file_b3 = blake3::hash(&pc_file_data);
    let pc_file = pc_src.join("to_phone.dat");
    fs::write(&pc_file, &pc_file_data).unwrap();

    // Start mock phone agent server
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let agent_port = listener.local_addr().unwrap().port();
    let phone_root_c = phone_root.clone();

    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let pr = phone_root_c.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let mut reader = BufReader::new(stream);
                while let Ok(Some(req)) = read_json_line(&mut reader) {
                    match req["cmd"].as_str().unwrap_or("") {
                        "WALK_TREE" => {
                            let cam = pr.join("Camera").join("img_001.jpg");
                            let sz = fs::metadata(&cam).map(|m| m.len()).unwrap_or(0);
                            let _ = write_json_line(
                                &mut writer,
                                &json!({
                                    "ok": true,
                                    "files": [{
                                        "path": cam.to_string_lossy().to_string(),
                                        "rel_path": "Camera/img_001.jpg",
                                        "size": sz,
                                        "mtime_ms": 0
                                    }]
                                }),
                            );
                        }
                        "PULL_FILE" => {
                            let p = PathBuf::from(req["path"].as_str().unwrap());
                            let data = fs::read(&p).unwrap();
                            let sha = hex::encode(Sha256::digest(&data));
                            let _ = write_json_line(
                                &mut writer,
                                &json!({"ok": true, "size": data.len(), "mtime_ms": 0}),
                            );
                            let _ = writer.write_all(&data);
                            let _ = writer.flush();
                            let _ = write_json_line(&mut writer, &json!({"sha256": sha}));
                        }
                        "DELETE_FILE" => {
                            let p = PathBuf::from(req["path"].as_str().unwrap());
                            let _ = fs::remove_file(&p);
                            let _ = write_json_line(&mut writer, &json!({"ok": true}));
                        }
                        "WRITE_FILE" => {
                            let dest_dir = PathBuf::from(req["dest_dir"].as_str().unwrap());
                            let rel = req["rel_path"].as_str().unwrap();
                            let sz = req["size"].as_u64().unwrap() as usize;
                            let _ = write_json_line(&mut writer, &json!({"ok": true, "action": "SEND"}));
                            let mut buf = vec![0u8; sz];
                            reader.read_exact(&mut buf).unwrap();
                            let trailer = read_json_line(&mut reader).unwrap().unwrap();
                            let got_sha = hex::encode(Sha256::digest(&buf));
                            assert_eq!(trailer["sha256"].as_str().unwrap(), got_sha);
                            let target = dest_dir.join(rel);
                            fs::create_dir_all(target.parent().unwrap()).unwrap();
                            fs::write(&target, &buf).unwrap();
                            let _ = write_json_line(
                                &mut writer,
                                &json!({"ok": true, "status": "COMMIT_VERIFIED_OK", "sha256": got_sha}),
                            );
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // 1. Pull Move from mock phone -> PC
    let c1 = Arc::new(JobLiveCounters::default());
    let hooks1 = Default::default();
    transfer_wifi_phone_to_pc(
        "127.0.0.1",
        agent_port,
        &[phone_root.join("Camera").to_string_lossy().to_string()],
        &pc_dest,
        TransferOp::Move,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SafeOverwrite,
        &c1,
        &hooks1,
    )
    .unwrap();

    assert_eq!(c1.verified_files.load(Ordering::Relaxed), 1);
    assert!(!cam_file.exists(), "Исходник на телефоне должен быть удалён после подтверждения");
    let copied = pc_dest.join("Camera").join("img_001.jpg");
    assert_eq!(compute_file_blake3(&copied).unwrap().0, cam_b3);

    // 2. Push Copy from PC -> mock phone
    let c2 = Arc::new(JobLiveCounters::default());
    let hooks2 = Default::default();
    let phone_inbox = phone_root.join("Inbox");
    fs::create_dir_all(&phone_inbox).unwrap();
    transfer_pc_to_wifi_phone(
        &[pc_file.clone()],
        "127.0.0.1",
        agent_port,
        &phone_inbox.to_string_lossy(),
        TransferOp::Copy,
        &c2,
        &hooks2,
    )
    .unwrap();

    assert_eq!(c2.verified_files.load(Ordering::Relaxed), 1);
    let arrived = phone_inbox.join("to_phone.dat");
    assert_eq!(compute_file_blake3(&arrived).unwrap().0, pc_file_b3);
}

#[test]
fn test_web_portal_upload_and_list() {
    let root = TempDirGuard::new("web_portal");
    let dest_dir = root.0.join("dest");
    let src_dir = root.0.join("src");
    fs::create_dir_all(&dest_dir).unwrap();
    fs::create_dir_all(&src_dir).unwrap();
    fs::write(src_dir.join("sample.txt"), b"hello-from-pc").unwrap();

    let sched = TransferScheduler::new_with_journal_dir(root.0.join("_journal"));
    let hub = Arc::new(WifiHubState::new(sched, dest_dir.clone(), src_dir));
    let token = hub.session_token.clone();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let web_port = listener.local_addr().unwrap().port();
    let hub_c = Arc::clone(&hub);
    std::thread::spawn(move || serve_web_listener(hub_c, listener));
    std::thread::sleep(Duration::from_millis(20));

    let payload = pseudo_bytes(555, 64 * 1024);
    let mut s = TcpStream::connect(("127.0.0.1", web_port)).unwrap();
    let req = format!(
        "PUT /api/upload?t={token}&name=web_photo.bin HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    s.write_all(req.as_bytes()).unwrap();
    s.write_all(&payload).unwrap();
    s.flush().unwrap();

    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    assert!(resp.contains("200 OK"), "Web upload response: {resp}");
    assert!(resp.contains("\"ok\":true"));

    let uploaded = dest_dir.join("web_photo.bin");
    assert!(uploaded.exists());
    assert_eq!(
        compute_file_blake3(&uploaded).unwrap().0,
        blake3::hash(&payload)
    );
}
