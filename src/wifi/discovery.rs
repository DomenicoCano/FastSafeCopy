use crate::wifi::{WifiHubState, FSCT_PORT, WEB_PORT};
use serde_json::Value;
use std::net::UdpSocket;
use std::sync::Arc;
use std::time::Duration;

pub fn broadcast_discover_once(discovery_port: u16) {
    std::thread::spawn(move || {
        if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
            let _ = sock.set_broadcast(true);
            let _ = sock.send_to(b"FSC_DISCOVER_V1", ("255.255.255.255", discovery_port));
        }
    });
}

pub fn spawn_discovery_service(hub: Arc<WifiHubState>, discovery_port: u16) {
    std::thread::spawn(move || {
        let Ok(sock) = UdpSocket::bind(("0.0.0.0", discovery_port)) else {
            return;
        };
        let _ = sock.set_broadcast(true);
        let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf = [0u8; 4096];

        loop {
            match sock.recv_from(&mut buf) {
                Ok((n, peer)) => {
                    let text = String::from_utf8_lossy(&buf[..n]).trim().to_string();
                    if text == "FSC_DISCOVER_V1" {
                        let reply = serde_json::json!({
                            "magic": "FSC_PC_V1",
                            "pc_name": hub.pc_name,
                            "http_port": WEB_PORT,
                            "fsct_port": FSCT_PORT,
                            "token": hub.session_token,
                        });
                        let _ = sock.send_to(reply.to_string().as_bytes(), peer);
                    } else if text.starts_with('{') {
                        if let Ok(val) = serde_json::from_str::<Value>(&text) {
                            if val.get("magic").and_then(|v| v.as_str()) == Some("FSC_PHONE_V1") {
                                let device_id = val
                                    .get("device_id")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("android")
                                    .to_string();
                                let model = val
                                    .get("model")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("Android")
                                    .to_string();
                                let port = val
                                    .get("port")
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(8790) as u16;
                                hub.upsert_phone(device_id, model, peer.ip().to_string(), port);
                            }
                        }
                    }
                }
                Err(_) => continue,
            }
        }
    });
}
