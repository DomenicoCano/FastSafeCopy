use crate::engine::integrity::{
    create_preallocated_part, flush_and_close, part_path_for, verify_and_commit_part,
};
use crate::wifi::hotspot::locate_apk_file;
use crate::wifi::protocol::sanitize_rel_path;
use crate::wifi::WifiHubState;
use anyhow::Result;
use serde_json::json;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub fn spawn_web_portal(hub: Arc<WifiHubState>, port: u16) {
    std::thread::spawn(move || {
        let Ok(listener) = TcpListener::bind(("0.0.0.0", port)) else {
            return;
        };
        serve_web_listener(hub, listener);
    });
}

pub fn serve_web_listener(hub: Arc<WifiHubState>, listener: TcpListener) {
    for stream in listener.incoming().flatten() {
        let hub_c = Arc::clone(&hub);
        std::thread::spawn(move || {
            let _ = handle_http(hub_c, stream);
        });
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn parse_query_param(target: &str, key: &str) -> Option<String> {
    let (_, q) = target.split_once('?')?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(percent_decode(v));
            }
        }
    }
    None
}

fn send_response(stream: &mut TcpStream, status: &str, content_type: &str, body: &[u8]) -> Result<()> {
    let hdr = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",
        body.len()
    );
    stream.write_all(hdr.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

fn handle_http(hub: Arc<WifiHubState>, stream: TcpStream) -> Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);

    let mut req_line = String::new();
    if reader.read_line(&mut req_line)? == 0 {
        return Ok(());
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");

    let mut content_length: u64 = 0;
    loop {
        let mut hline = String::new();
        let n = reader.read_line(&mut hline)?;
        if n == 0 || hline == "\r\n" || hline == "\n" {
            break;
        }
        if let Some((k, v)) = hline.split_once(':') {
            if k.trim().eq_ignore_ascii_case("Content-Length") {
                content_length = v.trim().parse::<u64>().unwrap_or(0);
            }
        }
    }

    let path = target.split('?').next().unwrap_or("/");
    let token = parse_query_param(target, "t").unwrap_or_default();
    if !hub.session_token.is_empty() && token != hub.session_token {
        return send_response(
            &mut writer,
            "403 Forbidden",
            "text/plain; charset=utf-8",
            "Неверный токен доступа. Отсканируйте QR-код с экрана FastSafeCopy.".as_bytes(),
        );
    }

    match (method, path) {
        ("GET", "/") => {
            let html = build_portal_html(&hub.pc_name, &token);
            send_response(&mut writer, "200 OK", "text/html; charset=utf-8", html.as_bytes())
        }
        ("GET", "/download/FastSafeCopy.apk") => {
            if let Some(apk_path) = locate_apk_file() {
                let meta = fs::metadata(&apk_path)?;
                let len = meta.len();
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.android.package-archive\r\nContent-Disposition: attachment; filename=\"FastSafeCopy.apk\"\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
                );
                writer.write_all(hdr.as_bytes())?;
                let mut f = File::open(&apk_path)?;
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    let n = f.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    writer.write_all(&buf[..n])?;
                }
                writer.flush()?;
                Ok(())
            } else {
                send_response(
                    &mut writer,
                    "404 Not Found",
                    "text/plain; charset=utf-8",
                    "FastSafeCopy.apk не найден на ПК".as_bytes(),
                )
            }
        }
        ("GET", "/api/list") => {
            let src_dir = hub.active_source_dir.lock().unwrap().clone();
            let mut files = Vec::new();
            if let Ok(rd) = fs::read_dir(&src_dir) {
                for e in rd.flatten() {
                    if let Ok(m) = e.metadata() {
                        if m.is_file() {
                            files.push(json!({
                                "name": e.file_name().to_string_lossy().to_string(),
                                "size": m.len()
                            }));
                        }
                    }
                }
            }
            let body = serde_json::to_vec(&json!({
                "dir": src_dir.to_string_lossy().to_string(),
                "files": files
            }))?;
            send_response(&mut writer, "200 OK", "application/json; charset=utf-8", &body)
        }
        ("GET", "/api/download") => {
            let name = parse_query_param(target, "name").unwrap_or_default();
            let clean_name = Path::new(&name)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            let src_dir = hub.active_source_dir.lock().unwrap().clone();
            let file_path = src_dir.join(&clean_name);
            if !file_path.is_file() {
                return send_response(
                    &mut writer,
                    "404 Not Found",
                    "text/plain; charset=utf-8",
                    "Файл не найден".as_bytes(),
                );
            }
            let len = fs::metadata(&file_path)?.len();
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"{clean_name}\"\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
            );
            writer.write_all(hdr.as_bytes())?;
            let mut f = File::open(&file_path)?;
            let mut buf = vec![0u8; 256 * 1024];
            loop {
                let n = f.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                writer.write_all(&buf[..n])?;
            }
            writer.flush()?;
            Ok(())
        }
        ("PUT" | "POST", "/api/upload") => {
            let name = parse_query_param(target, "name").unwrap_or_else(|| "upload.bin".to_string());
            let dest_dir = hub.active_dest_dir.lock().unwrap().clone();
            let profile = *hub.active_profile.lock().unwrap();
            let target_dest = sanitize_rel_path(&dest_dir, &name);
            if let Some(p) = target_dest.parent() {
                fs::create_dir_all(p)?;
            }
            let part_path = part_path_for(&target_dest);
            let mut dst_file = create_preallocated_part(&part_path, content_length)?;
            let mut b3 = blake3::Hasher::new();
            let mut buf = vec![0u8; 256 * 1024];
            let mut rem = content_length;
            let mut written = 0u64;

            while rem > 0 {
                let to_read = (buf.len() as u64).min(rem) as usize;
                let n = reader.read(&mut buf[..to_read])?;
                if n == 0 {
                    break;
                }
                b3.update(&buf[..n]);
                dst_file.write_all(&buf[..n])?;
                written += n as u64;
                rem -= n as u64;
            }
            flush_and_close(dst_file)?;

            if written != content_length {
                let _ = fs::remove_file(&part_path);
                let body = serde_json::to_vec(&json!({
                    "ok": false,
                    "error": format!("Неполная загрузка: {written}/{content_length}")
                }))?;
                return send_response(&mut writer, "400 Bad Request", "application/json", &body);
            }

            let res = verify_and_commit_part(
                &part_path,
                &target_dest,
                content_length,
                Some(b3.finalize()),
                profile,
                None,
                true,
                None,
                None,
            );
            match res {
                Ok(h) => {
                    let body = serde_json::to_vec(&json!({
                        "ok": true,
                        "blake3": h.to_hex().to_string()
                    }))?;
                    send_response(&mut writer, "200 OK", "application/json", &body)
                }
                Err(e) => {
                    let body = serde_json::to_vec(&json!({
                        "ok": false,
                        "error": format!("{e:#}")
                    }))?;
                    send_response(&mut writer, "500 Internal Server Error", "application/json", &body)
                }
            }
        }
        _ => send_response(&mut writer, "404 Not Found", "text/plain", b"Not Found"),
    }
}

fn build_portal_html(pc_name: &str, token: &str) -> String {
    format!(
        r#"<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>FastSafeCopy Wi-Fi — {pc_name}</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; background:#14171d; color:#f3f4f6; margin:0; padding:16px; }}
  .card {{ background:#1e232d; border-radius:12px; padding:16px; margin-bottom:14px; border:1px solid #2d3544; }}
  h1 {{ color:#38bdf8; font-size:20px; margin:0 0 6px; }}
  .sub {{ color:#9ca3af; font-size:13px; margin-bottom:12px; }}
  .btn {{ display:block; width:100%; box-sizing:border-box; text-align:center; padding:13px; border-radius:10px; font-weight:700; text-decoration:none; border:none; cursor:pointer; font-size:15px; }}
  .btn-apk {{ background:#22c55e; color:#08120c; margin-bottom:8px; }}
  .btn-up {{ background:#38bdf8; color:#081018; margin-top:10px; }}
  progress {{ width:100%; height:14px; margin-top:10px; }}
  .file-row {{ display:flex; justify-content:space-between; padding:8px 0; border-bottom:1px solid #2a313f; font-size:14px; }}
  a.dl {{ color:#38bdf8; text-decoration:none; font-weight:600; }}
</style>
</head>
<body>
  <div class="card">
    <h1>⚡ FastSafeCopy Wi-Fi</h1>
    <div class="sub">Подключено к ПК: <b>{pc_name}</b> • Без потери данных (BLAKE3)</div>
    <a class="btn btn-apk" href="/download/FastSafeCopy.apk?t={token}">📲 Скачать FastSafeCopy.apk (папки целиком + безопасное перемещение)</a>
  </div>
  <div class="card">
    <b>📤 Быстрая отправка файлов на ПК (через браузер)</b>
    <input id="picker" type="file" multiple style="margin-top:10px;width:100%;color:#d1d5db;">
    <button class="btn btn-up" onclick="uploadFiles()">🚀 Отправить выбранное на ПК</button>
    <progress id="prog" value="0" max="100"></progress>
    <div id="status" class="sub" style="margin-top:8px;">Выберите файлы и нажмите отправить</div>
  </div>
  <div class="card">
    <b>📥 Скачать с ПК (текущая папка Источника)</b>
    <div id="pcFiles" class="sub" style="margin-top:8px;">Загрузка списка...</div>
  </div>
<script>
const TOKEN = "{token}";
async function uploadFiles() {{
  const files = document.getElementById('picker').files;
  if (!files.length) return;
  const st = document.getElementById('status');
  const prog = document.getElementById('prog');
  for (let i = 0; i < files.length; i++) {{
    const f = files[i];
    await new Promise((resolve, reject) => {{
      const xhr = new XMLHttpRequest();
      xhr.open('PUT', '/api/upload?t=' + encodeURIComponent(TOKEN) + '&name=' + encodeURIComponent(f.name));
      xhr.upload.onprogress = (e) => {{
        if (e.lengthComputable) {{
          const pct = Math.round((e.loaded / e.total) * 100);
          prog.value = pct;
          st.textContent = 'Файл ' + (i+1) + '/' + files.length + ': ' + f.name + ' (' + pct + '%)';
        }}
      }};
      xhr.onload = () => xhr.status === 200 ? resolve() : reject(xhr.responseText);
      xhr.onerror = () => reject('Сбой сети');
      xhr.send(f);
    }});
  }}
  prog.value = 100;
  st.textContent = '✅ Все ' + files.length + ' файл(ов) доставлены и проверены на диске ПК!';
}}
fetch('/api/list?t=' + encodeURIComponent(TOKEN)).then(r=>r.json()).then(d=>{{
  const box = document.getElementById('pcFiles');
  if (!d.files || !d.files.length) {{ box.textContent = 'В выбранной папке ПК нет файлов'; return; }}
  box.innerHTML = d.files.slice(0, 60).map(f =>
    '<div class="file-row"><span>' + f.name + '</span><a class="dl" href="/api/download?t=' + encodeURIComponent(TOKEN) + '&name=' + encodeURIComponent(f.name) + '">Скачать</a></div>'
  ).join('');
}}).catch(()=>{{}});
</script>
</body>
</html>"#
    )
}
