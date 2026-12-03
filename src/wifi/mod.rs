pub mod discovery;
pub mod hotspot;
pub mod protocol;
pub mod web_portal;

use crate::engine::scheduler::TransferScheduler;
use crate::types::IntegrityProfile;
use qrcode::{EcLevel, QrCode};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::os::windows::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const CREATE_NO_WINDOW: u32 = 0x0800_0000;

pub const WEB_PORT: u16 = 8787;
pub const FSCT_PORT: u16 = 8788;
pub const DISCOVERY_PORT: u16 = 8789;

#[derive(Debug, Clone)]
pub struct NetworkInterfaceIp {
    pub ip: Ipv4Addr,
    pub label_ru: String,
    pub is_hotspot: bool,
}

#[derive(Debug, Clone)]
pub struct DiscoveredWifiPhone {
    pub device_id: String,
    pub model: String,
    pub ip: String,
    pub agent_port: u16,
    pub last_seen: Instant,
}

#[derive(Debug, Clone)]
pub struct QrMatrix {
    pub width: usize,
    pub modules: Vec<bool>,
}

pub struct WifiHubState {
    pub pc_name: String,
    pub session_token: String,
    pub active_dest_dir: Mutex<PathBuf>,
    pub active_source_dir: Mutex<PathBuf>,
    pub active_profile: Mutex<IntegrityProfile>,
    pub active_auto_split: Mutex<bool>,
    pub phones: Mutex<HashMap<String, DiscoveredWifiPhone>>,
    pub scheduler: TransferScheduler,
}

impl WifiHubState {
    pub fn new(scheduler: TransferScheduler, default_dest: PathBuf, default_src: PathBuf) -> Self {
        let pc_name = std::env::var("COMPUTERNAME").unwrap_or_else(|_| "FastSafeCopy-PC".to_string());
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(123456789);
        let token = format!("{:08X}", (nanos ^ 0xA5A5_5A5A_u128) as u32);
        Self {
            pc_name,
            session_token: token,
            active_dest_dir: Mutex::new(default_dest),
            active_source_dir: Mutex::new(default_src),
            active_profile: Mutex::new(IntegrityProfile::StrictBlake3),
            active_auto_split: Mutex::new(false),
            phones: Mutex::new(HashMap::new()),
            scheduler,
        }
    }

    pub fn upsert_phone(&self, device_id: String, model: String, ip: String, agent_port: u16) {
        let mut map = self.phones.lock().unwrap();
        map.insert(
            device_id.clone(),
            DiscoveredWifiPhone {
                device_id,
                model,
                ip,
                agent_port,
                last_seen: Instant::now(),
            },
        );
    }

    pub fn online_phones(&self) -> Vec<DiscoveredWifiPhone> {
        let mut map = self.phones.lock().unwrap();
        map.retain(|_, p| p.last_seen.elapsed().as_secs() < 20);
        let mut list: Vec<DiscoveredWifiPhone> = map.values().cloned().collect();
        list.sort_by(|a, b| a.model.cmp(&b.model));
        list
    }
}

static STARTED: OnceLock<Arc<WifiHubState>> = OnceLock::new();

pub fn start_wifi_hub(
    scheduler: TransferScheduler,
    default_dest: PathBuf,
    default_src: PathBuf,
) -> Arc<WifiHubState> {
    STARTED
        .get_or_init(|| {
            let hub = Arc::new(WifiHubState::new(scheduler, default_dest, default_src));
            discovery::spawn_discovery_service(Arc::clone(&hub), DISCOVERY_PORT);
            protocol::spawn_fsct_server(Arc::clone(&hub), FSCT_PORT);
            web_portal::spawn_web_portal(Arc::clone(&hub), WEB_PORT);
            discovery::broadcast_discover_once(DISCOVERY_PORT);
            hub
        })
        .clone()
}

pub fn build_qr_matrix(url: &str) -> Option<QrMatrix> {
    let code = QrCode::with_error_correction_level(url.as_bytes(), EcLevel::M).ok()?;
    let width = code.width();
    let modules = code
        .to_colors()
        .into_iter()
        .map(|c| matches!(c, qrcode::Color::Dark))
        .collect();
    Some(QrMatrix { width, modules })
}

pub fn enumerate_local_ipv4s() -> Vec<NetworkInterfaceIp> {
    let mut seen = Vec::<Ipv4Addr>::new();

    // Primary routing IP via UDP connect probe (no packets sent)
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                if let IpAddr::V4(v4) = addr.ip() {
                    if !v4.is_loopback() && !seen.contains(&v4) {
                        seen.push(v4);
                    }
                }
            }
        }
    }

    // Parse Windows `ipconfig` output to discover Mobile Hotspot 192.168.137.1 and Wi-Fi adapters
    if let Ok(out) = Command::new("ipconfig")
        .creation_flags(CREATE_NO_WINDOW)
        .output()
    {
        let text = String::from_utf8_lossy(&out.stdout);
        for line in text.lines() {
            if line.contains("IPv4") || line.contains("192.168.") || line.contains("10.") || line.contains("172.") {
                if let Some((_, right)) = line.split_once(':') {
                    let ip_str = right.trim().trim_end_matches("(Preferred)").trim();
                    if let Ok(v4) = ip_str.parse::<Ipv4Addr>() {
                        if !v4.is_loopback() && !v4.is_link_local() && !seen.contains(&v4) {
                            seen.push(v4);
                        }
                    }
                }
            }
        }
    }

    let mut out = Vec::new();
    for ip in seen {
        let oct = ip.octets();
        if oct[0] == 192 && oct[1] == 168 && oct[2] == 137 && oct[3] == 1 {
            out.push(NetworkInterfaceIp {
                ip,
                label_ru: format!("🚀 {ip} — Прямой 5 ГГц Хотспот ПК (Макс. скорость)"),
                is_hotspot: true,
            });
        } else if oct[0] == 100 && oct[1] >= 64 && oct[1] <= 127 {
            out.push(NetworkInterfaceIp {
                ip,
                label_ru: format!("🌐 {ip} — Tailscale VPN (медленнее локального Wi-Fi)"),
                is_hotspot: false,
            });
        } else {
            out.push(NetworkInterfaceIp {
                ip,
                label_ru: format!("🏠 {ip} — Домашний Wi-Fi / Локальная сеть"),
                is_hotspot: false,
            });
        }
    }

    // Prioritize Direct Hotspot first, then LAN Wi-Fi, then VPN
    out.sort_by_key(|item| {
        if item.is_hotspot {
            0
        } else if item.ip.octets()[0] == 100 {
            2
        } else {
            1
        }
    });

    if out.is_empty() {
        out.push(NetworkInterfaceIp {
            ip: Ipv4Addr::new(127, 0, 0, 1),
            label_ru: "127.0.0.1 — Нет активной Wi-Fi сети".to_string(),
            is_hotspot: false,
        });
    }
    out
}
