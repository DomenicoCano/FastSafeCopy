use crate::engine::classifier::{classify_path, CategoryFilter, MediaCategory};
use crate::engine::journal::{
    app_data_root, dismiss_journal_job, list_resumable_manifests, JournalManifest,
};
use crate::engine::scheduler::TransferScheduler;
use crate::hardware::disk_probe::{get_free_space_for_path, probe_drives};
use crate::ipc::{build_job_from_ipc, start_ipc_listener, IpcCommand};
use crate::phone::{adb_backend, discover_phones, mtp_wpd, PhoneBackendKind, PhoneDevice, PhoneEntry};
use crate::shell_ext::{
    is_context_menu_registered, register_context_menu, unregister_context_menu,
};
use crate::types::{
    format_bytes, format_speed, ConflictPolicy, DriveHardware, DriveInfo, IntegrityProfile,
    JobPhase, JobRequest, JobSnapshot, MediaClass, MtpSourceItem, ResourceKey, TransferEndpoint,
    TransferOp,
};
use crate::wifi::discovery::broadcast_discover_once;
use crate::wifi::hotspot::{
    ensure_firewall_rule_elevated, install_apk_via_adb, locate_apk_file,
    open_mobile_hotspot_settings,
};
use crate::wifi::{
    build_qr_matrix, enumerate_local_ipv4s, protocol as wifi_protocol, start_wifi_hub,
    NetworkInterfaceIp, QrMatrix, WifiHubState, DISCOVERY_PORT, FSCT_PORT, WEB_PORT,
};
use eframe::egui;
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::os::windows::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const CREATE_NO_WINDOW: u32 = 0x0800_0000;

#[derive(Debug, Clone, PartialEq, Eq)]
enum PaneLocation {
    Local(PathBuf),
    Adb {
        serial: String,
        model: String,
        dir: String,
    },
    Mtp {
        device_id: String,
        friendly_name: String,
        object_id: String,
        breadcrumbs: Vec<(String, String)>,
    },
    Wifi {
        device_id: String,
        model: String,
        ip: String,
        port: u16,
        dir: String,
    },
}

#[derive(Debug, Clone)]
struct PaneItem {
    name: String,
    path_or_id: String,
    is_dir: bool,
    size: u64,
    modified: String,
    category: MediaCategory,
}

struct FilePaneState {
    location: PaneLocation,
    items: Vec<PaneItem>,
    selected: HashSet<String>,
    filter: String,
    category_filter: CategoryFilter,
    path_input: String,
    last_error: Option<String>,
    last_clicked_idx: Option<usize>,
}

impl FilePaneState {
    fn new_local(path: PathBuf) -> Self {
        let path_input = path.to_string_lossy().to_string();
        let mut pane = Self {
            location: PaneLocation::Local(path),
            items: Vec::new(),
            selected: HashSet::new(),
            filter: String::new(),
            category_filter: CategoryFilter::All,
            path_input,
            last_error: None,
            last_clicked_idx: None,
        };
        pane.refresh();
        pane
    }

    fn visible_target_ids(&self) -> Vec<String> {
        let flt = self.filter.to_lowercase();
        let cat_flt = self.category_filter;
        let files: Vec<String> = self
            .items
            .iter()
            .filter(|it| {
                !it.is_dir
                    && cat_flt.matches(it.category)
                    && (flt.is_empty() || it.name.to_lowercase().contains(&flt))
            })
            .map(|it| it.path_or_id.clone())
            .collect();
        if !files.is_empty() {
            files
        } else {
            self.items
                .iter()
                .filter(|it| flt.is_empty() || it.name.to_lowercase().contains(&flt))
                .map(|it| it.path_or_id.clone())
                .collect()
        }
    }

    fn select_all_visible(&mut self) {
        for id in self.visible_target_ids() {
            self.selected.insert(id);
        }
    }

    fn retain_matching_selected(&mut self) {
        let cat_flt = self.category_filter;
        let allowed: HashSet<&str> = self
            .items
            .iter()
            .filter(|it| it.is_dir || cat_flt.matches(it.category))
            .map(|it| it.path_or_id.as_str())
            .collect();
        self.selected.retain(|id| allowed.contains(id.as_str()));
        self.last_clicked_idx = None;
    }

    fn refresh(&mut self) {
        self.last_error = None;
        self.selected.clear();
        self.last_clicked_idx = None;
        match &self.location {
            PaneLocation::Local(dir) => {
                self.path_input = dir.to_string_lossy().to_string();
                match fs::read_dir(dir) {
                    Ok(rd) => {
                        let mut out = Vec::new();
                        for entry in rd.flatten() {
                            let path = entry.path();
                            let name = entry.file_name().to_string_lossy().to_string();
                            let meta = entry.metadata().ok();
                            let is_dir = meta.as_ref().map(|m| m.is_dir()).unwrap_or(false);
                            let size = if is_dir {
                                0
                            } else {
                                meta.as_ref().map(|m| m.len()).unwrap_or(0)
                            };
                            let path_str = path.to_string_lossy().to_string();
                            let category = if is_dir {
                                MediaCategory::Other
                            } else {
                                classify_path(&path_str, &name)
                            };
                            out.push(PaneItem {
                                name,
                                path_or_id: path_str,
                                is_dir,
                                size,
                                modified: String::new(),
                                category,
                            });
                        }
                        out.sort_by(|a, b| {
                            b.is_dir
                                .cmp(&a.is_dir)
                                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
                        });
                        self.items = out;
                    }
                    Err(e) => {
                        self.items.clear();
                        self.last_error = Some(format!("Ошибка чтения папки: {e}"));
                    }
                }
            }
            PaneLocation::Adb { serial, dir, .. } => {
                self.path_input = dir.clone();
                match adb_backend::list_dir(serial, dir) {
                    Ok(entries) => {
                        self.items = entries
                            .into_iter()
                            .map(|e| phone_entry_to_pane(e, None))
                            .collect();
                    }
                    Err(e) => {
                        self.items.clear();
                        self.last_error = Some(format!("{e:#}"));
                    }
                }
            }
            PaneLocation::Mtp {
                device_id,
                object_id,
                breadcrumbs,
                ..
            } => {
                let crumb_str = breadcrumbs
                    .iter()
                    .map(|(_, n)| n.as_str())
                    .collect::<Vec<_>>()
                    .join(" / ");
                self.path_input = if crumb_str.is_empty() {
                    "MTP: Корень".to_string()
                } else {
                    crumb_str.clone()
                };
                match mtp_wpd::list_mtp_children(device_id, Some(object_id)) {
                    Ok(entries) => {
                        self.items = entries
                            .into_iter()
                            .map(|e| phone_entry_to_pane(e, Some(&crumb_str)))
                            .collect();
                    }
                    Err(e) => {
                        self.items.clear();
                        self.last_error = Some(format!("{e:#}"));
                    }
                }
            }
            PaneLocation::Wifi { ip, port, dir, .. } => {
                self.path_input = dir.clone();
                match wifi_protocol::wifi_list_dir(ip, *port, dir) {
                    Ok(entries) => {
                        self.items = entries
                            .into_iter()
                            .map(|e| phone_entry_to_pane(e, None))
                            .collect();
                    }
                    Err(e) => {
                        self.items.clear();
                        self.last_error = Some(format!("{e:#}"));
                    }
                }
            }
        }
    }

    fn go_up(&mut self) {
        match self.location.clone() {
            PaneLocation::Local(dir) => {
                if let Some(parent) = dir.parent() {
                    self.location = PaneLocation::Local(parent.to_path_buf());
                    self.refresh();
                }
            }
            PaneLocation::Adb { serial, model, dir } => {
                let trimmed = dir.trim_end_matches('/');
                if let Some((parent, _)) = trimmed.rsplit_once('/') {
                    let next = if parent.is_empty() { "/" } else { parent };
                    self.location = PaneLocation::Adb {
                        serial,
                        model,
                        dir: next.to_string(),
                    };
                    self.refresh();
                }
            }
            PaneLocation::Wifi {
                device_id,
                model,
                ip,
                port,
                dir,
            } => {
                let trimmed = dir.trim_end_matches('/');
                if let Some((parent, _)) = trimmed.rsplit_once('/') {
                    let next = if parent.is_empty() { "/" } else { parent };
                    self.location = PaneLocation::Wifi {
                        device_id,
                        model,
                        ip,
                        port,
                        dir: next.to_string(),
                    };
                    self.refresh();
                }
            }
            PaneLocation::Mtp {
                device_id,
                friendly_name,
                mut breadcrumbs,
                ..
            } => {
                if breadcrumbs.len() > 1 {
                    breadcrumbs.pop();
                    let next_id = breadcrumbs
                        .last()
                        .map(|(id, _)| id.clone())
                        .unwrap_or_else(|| "DEVICE".to_string());
                    self.location = PaneLocation::Mtp {
                        device_id,
                        friendly_name,
                        object_id: next_id,
                        breadcrumbs,
                    };
                    self.refresh();
                }
            }
        }
    }
}

fn phone_entry_to_pane(e: PhoneEntry, parent_hint: Option<&str>) -> PaneItem {
    let category = if e.is_dir {
        MediaCategory::Other
    } else {
        let hint = match parent_hint {
            Some(p) if !p.is_empty() => format!("{p}/{}", e.name),
            _ => e.path_or_id.clone(),
        };
        classify_path(&hint, &e.name)
    };
    PaneItem {
        name: e.name,
        path_or_id: e.path_or_id,
        is_dir: e.is_dir,
        size: e.size,
        modified: e.modified,
        category,
    }
}

pub struct FastSafeCopyApp {
    scheduler: TransferScheduler,
    drives: Vec<DriveInfo>,
    phones: Vec<PhoneDevice>,
    left_pane: FilePaneState,
    right_pane: FilePaneState,
    op: TransferOp,
    profile: IntegrityProfile,
    conflict_policy: ConflictPolicy,
    auto_split_categories: bool,
    context_menu_enabled: bool,
    status_toast: Option<(String, bool, Instant)>,
    speed_history: VecDeque<f64>,
    last_graph_sample: Instant,
    resumable_jobs: Vec<JournalManifest>,
    show_adb_help: bool,
    show_wifi_modal: bool,
    show_new_folder_modal: bool,
    new_folder_name: String,
    dropped_sources: Vec<PathBuf>,
    ipc_rx: Receiver<IpcCommand>,
    wifi_hub: Arc<WifiHubState>,
    wifi_ips: Vec<NetworkInterfaceIp>,
    selected_wifi_ip_idx: usize,
    qr_cache: Option<(String, QrMatrix)>,
    demo_state: Option<DemoCaptureState>,
}

struct DemoCaptureState {
    out_dir: PathBuf,
    step: u8,
    frame_wait: u8,
    requested: bool,
    jobs: Vec<JobSnapshot>,
}

impl FastSafeCopyApp {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        initial_ipc: Vec<IpcCommand>,
        demo_out_dir: Option<PathBuf>,
    ) -> Self {
        configure_fonts_and_style(&cc.egui_ctx);

        if let Some(out_dir) = demo_out_dir {
            return Self::new_demo(out_dir);
        }

        let drives = probe_drives();
        let left_default = drives
            .first()
            .map(|d| d.root_path.clone())
            .unwrap_or_else(|| PathBuf::from("C:\\"));
        let right_default = drives
            .get(1)
            .or_else(|| drives.first())
            .map(|d| d.root_path.clone())
            .unwrap_or_else(|| PathBuf::from("C:\\"));

        let phones = discover_phones();
        let scheduler = TransferScheduler::default();
        let wifi_hub = start_wifi_hub(
            scheduler.clone(),
            right_default.clone(),
            left_default.clone(),
        );
        let wifi_ips = enumerate_local_ipv4s();
        let resumable_jobs = list_resumable_manifests(&app_data_root());
        let (ipc_tx, ipc_rx) = mpsc::channel();
        start_ipc_listener(move |cmd| {
            let _ = ipc_tx.send(cmd);
        });

        let mut app = Self {
            scheduler,
            drives,
            phones,
            left_pane: FilePaneState::new_local(left_default),
            right_pane: FilePaneState::new_local(right_default),
            op: TransferOp::Copy,
            profile: IntegrityProfile::StrictBlake3,
            conflict_policy: ConflictPolicy::SkipIdentical,
            auto_split_categories: false,
            context_menu_enabled: is_context_menu_registered(),
            status_toast: None,
            speed_history: VecDeque::from(vec![0.0; 90]),
            last_graph_sample: Instant::now(),
            resumable_jobs,
            show_adb_help: false,
            show_wifi_modal: false,
            show_new_folder_modal: false,
            new_folder_name: "Новая папка".to_string(),
            dropped_sources: Vec::new(),
            ipc_rx,
            wifi_hub,
            wifi_ips,
            selected_wifi_ip_idx: 0,
            qr_cache: None,
            demo_state: None,
        };

        for cmd in initial_ipc {
            app.handle_ipc_command(cmd);
        }
        app
    }

    fn new_demo(out_dir: PathBuf) -> Self {
        let _ = fs::create_dir_all(&out_dir);
        let scheduler = TransferScheduler::default();
        let wifi_hub = Arc::new(WifiHubState {
            pc_name: "PC".to_string(),
            session_token: "••••••••".to_string(),
            active_dest_dir: std::sync::Mutex::new(PathBuf::from(r"D:\Архив")),
            active_source_dir: std::sync::Mutex::new(PathBuf::from("/sdcard/DCIM/Camera")),
            active_profile: std::sync::Mutex::new(IntegrityProfile::StrictBlake3),
            active_auto_split: std::sync::Mutex::new(true),
            phones: std::sync::Mutex::new(std::collections::HashMap::new()),
            scheduler: scheduler.clone(),
        });
        wifi_hub.upsert_phone(
            "demo-phone".to_string(),
            "Смартфон".to_string(),
            "192.168.•••.•••".to_string(),
            8790,
        );

        let drives = vec![
            DriveInfo {
                letter: 'C',
                root_path: PathBuf::from("C:\\"),
                label: "System".to_string(),
                fs_name: "NTFS".to_string(),
                total_bytes: 999 * 1024 * 1024 * 1024,
                free_bytes: 412 * 1024 * 1024 * 1024,
                hardware: DriveHardware {
                    volume_root: "C:\\".to_string(),
                    physical_disk_id: Some(0),
                    media_class: MediaClass::NvmeSsd,
                    bus_type: 17,
                    incurs_seek_penalty: Some(false),
                },
            },
            DriveInfo {
                letter: 'D',
                root_path: PathBuf::from("D:\\"),
                label: "Archive".to_string(),
                fs_name: "NTFS".to_string(),
                total_bytes: 240 * 1024 * 1024 * 1024,
                free_bytes: 85 * 1024 * 1024 * 1024,
                hardware: DriveHardware {
                    volume_root: "D:\\".to_string(),
                    physical_disk_id: Some(1),
                    media_class: MediaClass::SataSsd,
                    bus_type: 11,
                    incurs_seek_penalty: Some(false),
                },
            },
            DriveInfo {
                letter: 'E',
                root_path: PathBuf::from("E:\\"),
                label: "OldHDD".to_string(),
                fs_name: "NTFS".to_string(),
                total_bytes: 1_000 * 1024 * 1024 * 1024,
                free_bytes: 280 * 1024 * 1024 * 1024,
                hardware: DriveHardware {
                    volume_root: "E:\\".to_string(),
                    physical_disk_id: Some(3),
                    media_class: MediaClass::Hdd,
                    bus_type: 11,
                    incurs_seek_penalty: Some(true),
                },
            },
            DriveInfo {
                letter: 'F',
                root_path: PathBuf::from("F:\\"),
                label: "BackupUSB".to_string(),
                fs_name: "NTFS".to_string(),
                total_bytes: 500 * 1024 * 1024 * 1024,
                free_bytes: 320 * 1024 * 1024 * 1024,
                hardware: DriveHardware {
                    volume_root: "F:\\".to_string(),
                    physical_disk_id: Some(2),
                    media_class: MediaClass::UsbExternal,
                    bus_type: 7,
                    incurs_seek_penalty: Some(true),
                },
            },
        ];

        let left_items = vec![
            PaneItem { name: "Album_01".into(), path_or_id: "/sdcard/DCIM/Camera/Album_01".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
            PaneItem { name: "IMG_0001.jpg".into(), path_or_id: "/sdcard/DCIM/Camera/IMG_0001.jpg".into(), is_dir: false, size: 4_820_000, modified: "".into(), category: MediaCategory::Photo },
            PaneItem { name: "IMG_0002.jpg".into(), path_or_id: "/sdcard/DCIM/Camera/IMG_0002.jpg".into(), is_dir: false, size: 5_140_000, modified: "".into(), category: MediaCategory::Photo },
            PaneItem { name: "IMG_0003.heic".into(), path_or_id: "/sdcard/DCIM/Camera/IMG_0003.heic".into(), is_dir: false, size: 3_410_000, modified: "".into(), category: MediaCategory::Photo },
            PaneItem { name: "IMG_0004.dng".into(), path_or_id: "/sdcard/DCIM/Camera/IMG_0004.dng".into(), is_dir: false, size: 18_500_000, modified: "".into(), category: MediaCategory::Photo },
            PaneItem { name: "VID_0001.mp4".into(), path_or_id: "/sdcard/DCIM/Camera/VID_0001.mp4".into(), is_dir: false, size: 245_000_000, modified: "".into(), category: MediaCategory::Video },
            PaneItem { name: "VID_0002.mp4".into(), path_or_id: "/sdcard/DCIM/Camera/VID_0002.mp4".into(), is_dir: false, size: 184_000_000, modified: "".into(), category: MediaCategory::Video },
            PaneItem { name: "Screenshot_01.png".into(), path_or_id: "/sdcard/DCIM/Camera/Screenshot_01.png".into(), is_dir: false, size: 1_280_000, modified: "".into(), category: MediaCategory::Screenshot },
            PaneItem { name: "Screenshot_02.png".into(), path_or_id: "/sdcard/DCIM/Camera/Screenshot_02.png".into(), is_dir: false, size: 1_450_000, modified: "".into(), category: MediaCategory::Screenshot },
            PaneItem { name: "Screenrecorder_01.mp4".into(), path_or_id: "/sdcard/DCIM/Camera/Screenrecorder_01.mp4".into(), is_dir: false, size: 92_300_000, modified: "".into(), category: MediaCategory::ScreenRecording },
        ];
        let mut left_selected = HashSet::new();
        for it in left_items.iter().skip(1) {
            left_selected.insert(it.path_or_id.clone());
        }

        let right_items = vec![
            PaneItem { name: "Фото".into(), path_or_id: r"D:\Архив\Фото".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
            PaneItem { name: "Видео".into(), path_or_id: r"D:\Архив\Видео".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
            PaneItem { name: "Скриншоты".into(), path_or_id: r"D:\Архив\Скриншоты".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
            PaneItem { name: "Записи экрана".into(), path_or_id: r"D:\Архив\Записи экрана".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
        ];

        let mut speed_history = VecDeque::with_capacity(90);
        for i in 0..90 {
            let mbps = 96.0 + ((i as f64 * 0.25).sin() * 18.0) + ((i as f64 * 0.6).cos() * 9.0);
            speed_history.push_back(mbps * 1024.0 * 1024.0);
        }

        let jobs = vec![
            JobSnapshot {
                id: "demo_1".into(),
                title: "Копирование -> Смартфон Wi-Fi + Авто-раскладка".into(),
                op: TransferOp::Copy,
                profile: IntegrityProfile::StrictBlake3,
                phase: JobPhase::Transferring,
                wait_reason: None,
                current_file: "Видео/VID_0001.mp4".into(),
                total_files: 326,
                done_files: 241,
                skipped_files: 0,
                failed_files: 0,
                verified_files: 241,
                salvaged_files: 0,
                damaged_bytes: 0,
                total_bytes: 4_800_000_000,
                done_bytes: 3_552_000_000,
                speed_bps: 124.6 * 1024.0 * 1024.0,
                avg_speed_bps: 112.3 * 1024.0 * 1024.0,
                peak_speed_bps: 138.4 * 1024.0 * 1024.0,
                eta_seconds: Some(11),
                errors: Vec::new(),
                elapsed_secs: 31.6,
                resources: vec![ResourceKey::PhysicalDisk(1), ResourceKey::PhoneWifi("demo".into())],
            },
            JobSnapshot {
                id: "demo_2".into(),
                title: "Перемещение -> Архив (D: -> F:)".into(),
                op: TransferOp::Move,
                profile: IntegrityProfile::ParanoidNoCache,
                phase: JobPhase::QueuedWaiting,
                wait_reason: Some("Ожидание ресурса: Физический диск #1".into()),
                current_file: String::new(),
                total_files: 1240,
                done_files: 0,
                skipped_files: 0,
                failed_files: 0,
                verified_files: 0,
                salvaged_files: 0,
                damaged_bytes: 0,
                total_bytes: 2_100_000_000,
                done_bytes: 0,
                speed_bps: 0.0,
                avg_speed_bps: 0.0,
                peak_speed_bps: 0.0,
                eta_seconds: None,
                errors: Vec::new(),
                elapsed_secs: 0.0,
                resources: vec![ResourceKey::PhysicalDisk(1), ResourceKey::PhysicalDisk(2)],
            },
        ];

        Self {
            scheduler,
            drives,
            phones: Vec::new(),
            left_pane: FilePaneState {
                location: PaneLocation::Wifi {
                    device_id: "demo-phone".into(),
                    model: "Смартфон".into(),
                    ip: "192.168.•••.•••".into(),
                    port: 8790,
                    dir: "/sdcard/DCIM/Camera".into(),
                },
                items: left_items,
                selected: left_selected,
                filter: String::new(),
                category_filter: CategoryFilter::All,
                path_input: "/sdcard/DCIM/Camera".into(),
                last_error: None,
                last_clicked_idx: None,
            },
            right_pane: FilePaneState {
                location: PaneLocation::Local(PathBuf::from(r"D:\Архив")),
                items: right_items,
                selected: HashSet::new(),
                filter: String::new(),
                category_filter: CategoryFilter::All,
                path_input: r"D:\Архив".into(),
                last_error: None,
                last_clicked_idx: None,
            },
            op: TransferOp::Copy,
            profile: IntegrityProfile::StrictBlake3,
            conflict_policy: ConflictPolicy::SkipIdentical,
            auto_split_categories: true,
            context_menu_enabled: true,
            status_toast: None,
            speed_history,
            last_graph_sample: Instant::now(),
            resumable_jobs: Vec::new(),
            show_adb_help: false,
            show_wifi_modal: false,
            show_new_folder_modal: false,
            new_folder_name: "Новая папка".to_string(),
            dropped_sources: Vec::new(),
            ipc_rx: mpsc::channel().1,
            wifi_hub,
            wifi_ips: vec![
                NetworkInterfaceIp {
                    ip: std::net::Ipv4Addr::new(192, 168, 137, 1),
                    label_ru: "🚀 192.168.•••.••• — Прямой 5 ГГц Хотспот ПК (Макс. скорость)".into(),
                    is_hotspot: true,
                },
                NetworkInterfaceIp {
                    ip: std::net::Ipv4Addr::new(192, 168, 1, 24),
                    label_ru: "🏠 192.168.•••.••• — Домашний Wi-Fi / Локальная сеть".into(),
                    is_hotspot: false,
                },
            ],
            selected_wifi_ip_idx: 0,
            qr_cache: None,
            demo_state: Some(DemoCaptureState {
                out_dir,
                step: 0,
                frame_wait: 0,
                requested: false,
                jobs,
            }),
        }
    }

    fn set_toast(&mut self, msg: impl Into<String>, is_err: bool) {
        self.status_toast = Some((msg.into(), is_err, Instant::now()));
    }

    fn handle_ipc_command(&mut self, cmd: IpcCommand) {
        match cmd {
            IpcCommand::Enqueue {
                op,
                sources,
                dest_dir,
            } => {
                if !sources.is_empty() {
                    let req = build_job_from_ipc(
                        op,
                        sources,
                        dest_dir.clone(),
                        self.profile,
                        self.conflict_policy,
                    );
                    self.scheduler.submit(req);
                    self.right_pane.location = PaneLocation::Local(dest_dir);
                    self.right_pane.refresh();
                    self.set_toast("Задание добавлено из Проводника в умную очередь", false);
                }
            }
            IpcCommand::FocusAndPreselect { sources } => {
                if let Some(first) = sources.first() {
                    if let Some(parent) = first.parent() {
                        self.left_pane.location = PaneLocation::Local(parent.to_path_buf());
                        self.left_pane.refresh();
                    }
                    for s in &sources {
                        self.left_pane
                            .selected
                            .insert(s.to_string_lossy().to_string());
                    }
                }
            }
        }
    }

    fn refresh_hardware_and_phones(&mut self) {
        self.drives = probe_drives();
        self.phones = discover_phones();
        self.wifi_ips = enumerate_local_ipv4s();
        broadcast_discover_once(DISCOVERY_PORT);
        let wifi_cnt = self.wifi_hub.online_phones().len();
        self.set_toast(
            format!(
                "Обновлено: дисков {}, USB {}, Wi-Fi {}",
                self.drives.len(),
                self.phones.len(),
                wifi_cnt
            ),
            false,
        );
    }

    fn launch_selected_transfer(&mut self) {
        let destination = match &self.right_pane.location {
            PaneLocation::Local(dir) => TransferEndpoint::LocalDir(dir.clone()),
            PaneLocation::Adb { serial, model, dir } => TransferEndpoint::AdbDir {
                serial: serial.clone(),
                model: model.clone(),
                dir: dir.clone(),
            },
            PaneLocation::Wifi {
                device_id,
                model,
                ip,
                port,
                dir,
            } => TransferEndpoint::WifiPhoneDir {
                device_id: device_id.clone(),
                model: model.clone(),
                ip: ip.clone(),
                port: *port,
                dir: dir.clone(),
            },
            PaneLocation::Mtp { .. } => {
                self.set_toast(
                    "Запись напрямую на MTP ограничена Windows; выберите папку на ПК, Wi-Fi или Турбо ADB",
                    true,
                );
                return;
            }
        };

        let (source, count_label) = match &self.left_pane.location {
            PaneLocation::Local(_) => {
                let mut paths: Vec<PathBuf> = if !self.dropped_sources.is_empty() {
                    self.dropped_sources.drain(..).collect()
                } else {
                    self.left_pane
                        .selected
                        .iter()
                        .map(PathBuf::from)
                        .collect()
                };
                if paths.is_empty() {
                    self.set_toast("Выберите файлы или папки в левой панели (Источник)", true);
                    return;
                }
                paths.sort();
                let label = if paths.len() == 1 {
                    paths[0]
                        .file_name()
                        .map(|n| n.to_string_lossy().to_string())
                        .unwrap_or_else(|| "1 объект".to_string())
                } else {
                    format!("{} объектов", paths.len())
                };
                (TransferEndpoint::LocalPaths(paths), label)
            }
            PaneLocation::Adb { serial, model, .. } => {
                let paths: Vec<String> = self.left_pane.selected.iter().cloned().collect();
                if paths.is_empty() {
                    self.set_toast("Отметьте файлы или папки на смартфоне (ADB)", true);
                    return;
                }
                let label = format!("{} ({} поз.)", model, paths.len());
                (
                    TransferEndpoint::Adb {
                        serial: serial.clone(),
                        model: model.clone(),
                        paths,
                    },
                    label,
                )
            }
            PaneLocation::Mtp {
                device_id,
                friendly_name,
                breadcrumbs,
                ..
            } => {
                let parent_hint = breadcrumbs
                    .iter()
                    .map(|(_, n)| n.as_str())
                    .collect::<Vec<_>>()
                    .join("/");
                let items: Vec<MtpSourceItem> = self
                    .left_pane
                    .items
                    .iter()
                    .filter(|i| self.left_pane.selected.contains(&i.path_or_id))
                    .map(|i| MtpSourceItem {
                        object_id: i.path_or_id.clone(),
                        name: i.name.clone(),
                        is_dir: i.is_dir,
                        size: i.size,
                        parent_hint: parent_hint.clone(),
                    })
                    .collect();
                if items.is_empty() {
                    self.set_toast("Отметьте файлы или папки на смартфоне (MTP)", true);
                    return;
                }
                let label = format!("{} ({} поз.)", friendly_name, items.len());
                (
                    TransferEndpoint::Mtp {
                        device_id: device_id.clone(),
                        friendly_name: friendly_name.clone(),
                        items,
                    },
                    label,
                )
            }
            PaneLocation::Wifi {
                device_id,
                model,
                ip,
                port,
                ..
            } => {
                let paths: Vec<String> = self.left_pane.selected.iter().cloned().collect();
                if paths.is_empty() {
                    self.set_toast("Отметьте файлы или папки на смартфоне (Wi-Fi)", true);
                    return;
                }
                let label = format!("{} Wi-Fi ({} поз.)", model, paths.len());
                (
                    TransferEndpoint::WifiPhone {
                        device_id: device_id.clone(),
                        model: model.clone(),
                        ip: ip.clone(),
                        port: *port,
                        paths,
                    },
                    label,
                )
            }
        };

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let cat_suffix = match self.left_pane.category_filter {
            CategoryFilter::All => String::new(),
            CategoryFilter::Only(c) => format!(" [{}]", c.label_ru()),
        };
        let split_suffix = if self.auto_split_categories {
            " + Авто-раскладка"
        } else {
            ""
        };
        let effective_op = if self.profile == IntegrityProfile::HddRescueToSsd {
            TransferOp::Copy
        } else {
            self.op
        };
        let req = JobRequest {
            id: format!("job_{now_ms}"),
            title: format!("{} -> {count_label}{cat_suffix}{split_suffix}", effective_op.label_ru()),
            op: effective_op,
            source,
            destination,
            profile: self.profile,
            conflict_policy: self.conflict_policy,
            resume_from_journal: false,
            category_filter: self.left_pane.category_filter,
            auto_split_categories: self.auto_split_categories,
        };
        self.scheduler.submit(req);
        self.left_pane.selected.clear();
        self.set_toast("Задание поставлено в умную очередь", false);
    }

    fn resume_manifest(&mut self, manifest: JournalManifest) {
        let req = JobRequest {
            id: manifest.job_id.clone(),
            title: format!("Докачка: {}", manifest.title),
            op: manifest.op,
            source: TransferEndpoint::LocalPaths(manifest.sources),
            destination: TransferEndpoint::LocalDir(manifest.dest_dir),
            profile: manifest.profile,
            conflict_policy: manifest.conflict_policy,
            resume_from_journal: true,
            category_filter: manifest.category_filter,
            auto_split_categories: manifest.auto_split_categories,
        };
        self.scheduler.submit(req);
        self.resumable_jobs
            .retain(|m| m.job_id != manifest.job_id);
        self.set_toast("Докачка запущена с пропуском подтверждённых файлов", false);
    }
}

impl eframe::App for FastSafeCopyApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        while let Ok(cmd) = self.ipc_rx.try_recv() {
            self.handle_ipc_command(cmd);
        }

        // Keep Wi-Fi Hub synced with active destination, source & integrity profile
        if let PaneLocation::Local(ref dir) = self.right_pane.location {
            *self.wifi_hub.active_dest_dir.lock().unwrap() = dir.clone();
        }
        if let PaneLocation::Local(ref dir) = self.left_pane.location {
            *self.wifi_hub.active_source_dir.lock().unwrap() = dir.clone();
        }
        *self.wifi_hub.active_profile.lock().unwrap() = self.profile;
        *self.wifi_hub.active_auto_split.lock().unwrap() = self.auto_split_categories;

        // Ctrl+A selects all visible files in Source pane when no text box is focused
        if !ctx.wants_keyboard_input()
            && ctx.input(|i| i.modifiers.command && i.key_pressed(egui::Key::A))
        {
            self.left_pane.select_all_visible();
        }

        // Capture OS drag & drop from Windows Explorer
        let dropped: Vec<PathBuf> = ctx.input(|i| {
            i.raw
                .dropped_files
                .iter()
                .filter_map(|f| f.path.clone())
                .collect()
        });
        if !dropped.is_empty() {
            if let Some(parent) = dropped[0].parent() {
                self.left_pane.location = PaneLocation::Local(parent.to_path_buf());
                self.left_pane.refresh();
            }
            for p in &dropped {
                self.left_pane
                    .selected
                    .insert(p.to_string_lossy().to_string());
            }
            self.dropped_sources = dropped;
            self.set_toast(
                "Файлы из Проводника добавлены в Источник! Нажмите «Скопировать» или «Переместить».",
                false,
            );
        }

        let (snapshots, demo_active) = if let Some(ref demo) = self.demo_state {
            (demo.jobs.clone(), true)
        } else {
            (self.scheduler.snapshots(), false)
        };
        let active_speed: f64 = snapshots
            .iter()
            .filter(|s| {
                matches!(
                    s.phase,
                    JobPhase::Preparing | JobPhase::Transferring | JobPhase::Verifying
                )
            })
            .map(|s| s.speed_bps)
            .sum();

        if !demo_active && self.last_graph_sample.elapsed().as_millis() >= 250 {
            self.speed_history.pop_front();
            self.speed_history.push_back(active_speed);
            self.last_graph_sample = Instant::now();
        }

        let has_active = snapshots.iter().any(|s| {
            matches!(
                s.phase,
                JobPhase::Preparing
                    | JobPhase::QueuedWaiting
                    | JobPhase::Transferring
                    | JobPhase::Verifying
            )
        });
        if has_active {
            ctx.request_repaint_after(std::time::Duration::from_millis(120));
        } else {
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }

        // Top toolbar
        egui::TopBottomPanel::top("top_bar")
            .frame(
                egui::Frame::none()
                    .fill(egui::Color32::from_rgb(24, 27, 33))
                    .inner_margin(egui::Margin::symmetric(14.0, 10.0)),
            )
            .show(ctx, |ui| {
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        egui::RichText::new("⚡ FastSafeCopy")
                            .size(19.0)
                            .strong()
                            .color(egui::Color32::from_rgb(56, 189, 248)),
                    );
                    ui.separator();

                    // Mode toggle
                    ui.selectable_value(
                        &mut self.op,
                        TransferOp::Copy,
                        egui::RichText::new("📋 Копирование").strong(),
                    );
                    let move_resp = ui.selectable_value(
                        &mut self.op,
                        TransferOp::Move,
                        egui::RichText::new("✂ Безопасное перемещение").strong(),
                    );
                    if self.profile == IntegrityProfile::HddRescueToSsd && self.op == TransferOp::Move {
                        self.op = TransferOp::Copy;
                        self.set_toast(
                            "В режиме спасения HDD перемещение отключено, чтобы не записывать удаления на старый диск",
                            false,
                        );
                    }
                    if self.profile == IntegrityProfile::HddRescueToSsd {
                        move_resp.on_hover_text(
                            "Отключено в режиме спасения HDD: старый диск работает строго только на чтение",
                        );
                    }
                    ui.separator();

                    // Integrity profile
                    ui.label("Защита:");
                    let prev_profile = self.profile;
                    egui::ComboBox::from_id_salt("integrity_combo")
                        .selected_text(self.profile.label_ru())
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.profile,
                                IntegrityProfile::StrictBlake3,
                                IntegrityProfile::StrictBlake3.label_ru(),
                            );
                            ui.selectable_value(
                                &mut self.profile,
                                IntegrityProfile::ParanoidNoCache,
                                IntegrityProfile::ParanoidNoCache.label_ru(),
                            );
                            ui.selectable_value(
                                &mut self.profile,
                                IntegrityProfile::FastStream,
                                IntegrityProfile::FastStream.label_ru(),
                            );
                            ui.selectable_value(
                                &mut self.profile,
                                IntegrityProfile::HddRescueToSsd,
                                IntegrityProfile::HddRescueToSsd.label_ru(),
                            )
                            .on_hover_text(
                                "1 поток чтения по физическим секторам (LCN) без прыжков головок, спасение файлов с битыми 4 КБ секторами, строгий Read-Only для старого диска и отчёт _ОТЧЁТ_МИГРАЦИИ_HDD.txt",
                            );
                        });
                    if self.profile == IntegrityProfile::HddRescueToSsd
                        && prev_profile != IntegrityProfile::HddRescueToSsd
                        && self.op == TransferOp::Move
                    {
                        self.op = TransferOp::Copy;
                        self.set_toast(
                            "💾 Режим Старый HDD -> SSD: включено Копирование (старый диск работает только на чтение)",
                            false,
                        );
                    }

                    egui::ComboBox::from_id_salt("conflict_combo")
                        .selected_text(self.conflict_policy.label_ru())
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.conflict_policy,
                                ConflictPolicy::SkipIdentical,
                                ConflictPolicy::SkipIdentical.label_ru(),
                            );
                            ui.selectable_value(
                                &mut self.conflict_policy,
                                ConflictPolicy::AutoRename,
                                ConflictPolicy::AutoRename.label_ru(),
                            );
                            ui.selectable_value(
                                &mut self.conflict_policy,
                                ConflictPolicy::SafeOverwrite,
                                ConflictPolicy::SafeOverwrite.label_ru(),
                            );
                        });

                    ui.separator();
                    let menu_label = if self.context_menu_enabled {
                        "📌 Меню Проводника: ВКЛ"
                    } else {
                        "📌 Меню Проводника: ВЫКЛ"
                    };
                    if ui.button(menu_label).clicked() {
                        if self.context_menu_enabled {
                            unregister_context_menu();
                            self.context_menu_enabled = false;
                            self.set_toast("Пункты меню Проводника удалены", false);
                        } else {
                            match register_context_menu() {
                                Ok(()) => {
                                    self.context_menu_enabled = true;
                                    self.set_toast(
                                        "Пункты FastSafeCopy добавлены в правый клик Проводника!",
                                        false,
                                    );
                                }
                                Err(e) => {
                                    self.set_toast(format!("Ошибка реестра: {e:#}"), true);
                                }
                            }
                        }
                    }

                    if ui.button("🔄 Диски и USB").clicked() {
                        self.refresh_hardware_and_phones();
                    }
                    let wifi_online = self.wifi_hub.online_phones().len();
                    let wifi_btn_txt = if wifi_online > 0 {
                        format!("📶 Wi-Fi Турбо / QR (онлайн: {wifi_online})")
                    } else {
                        "📶 Wi-Fi Турбо / QR".to_string()
                    };
                    let wifi_btn = egui::Button::new(
                        egui::RichText::new(wifi_btn_txt)
                            .strong()
                            .color(if wifi_online > 0 {
                                egui::Color32::from_rgb(74, 222, 128)
                            } else {
                                egui::Color32::from_rgb(56, 189, 248)
                            }),
                    );
                    if ui.add(wifi_btn).clicked() {
                        self.wifi_ips = enumerate_local_ipv4s();
                        broadcast_discover_once(DISCOVERY_PORT);
                        self.show_wifi_modal = true;
                    }
                    if ui.button("❓ Турбо ADB").clicked() {
                        self.show_adb_help = true;
                    }
                });

                if let Some((msg, is_err, ts)) = &self.status_toast {
                    if ts.elapsed().as_secs() < 6 {
                        ui.add_space(4.0);
                        let col = if *is_err {
                            egui::Color32::from_rgb(248, 113, 113)
                        } else {
                            egui::Color32::from_rgb(74, 222, 128)
                        };
                        ui.label(egui::RichText::new(msg).color(col).size(13.0));
                    }
                }
            });

        // Bottom telemetry + Smart Queue
        egui::TopBottomPanel::bottom("bottom_telemetry")
            .resizable(true)
            .default_height(245.0)
            .min_height(180.0)
            .frame(
                egui::Frame::none()
                    .fill(egui::Color32::from_rgb(20, 23, 29))
                    .inner_margin(egui::Margin::symmetric(14.0, 10.0)),
            )
            .show(ctx, |ui| {
                self.render_bottom_panel(ui, &snapshots);
            });

        // Main two-panel workspace
        egui::CentralPanel::default()
            .frame(
                egui::Frame::none()
                    .fill(egui::Color32::from_rgb(28, 31, 38))
                    .inner_margin(egui::Margin::symmetric(12.0, 10.0)),
            )
            .show(ctx, |ui| {
                // Recoverable crash journal banner
                if !self.resumable_jobs.is_empty() {
                    let first = self.resumable_jobs[0].clone();
                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(38, 49, 68))
                        .rounding(6.0)
                        .inner_margin(8.0)
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "♻ Обнаружено незавершённое задание: «{}» -> {}",
                                        first.title,
                                        first.dest_dir.display()
                                    ))
                                    .color(egui::Color32::from_rgb(147, 197, 253)),
                                );
                                if ui.button("▶ Продолжить (без повтора готовых)").clicked() {
                                    self.resume_manifest(first.clone());
                                }
                                if ui.button("✖ Убрать").clicked() {
                                    dismiss_journal_job(&app_data_root(), &first.job_id);
                                    self.resumable_jobs.remove(0);
                                }
                            });
                        });
                    ui.add_space(6.0);
                }

                // 1-click suggestion banner when migrating from HDD / external USB-HDD to NVMe / SATA SSD
                let show_hdd_to_ssd_hint = if self.profile != IntegrityProfile::HddRescueToSsd {
                    if let (PaneLocation::Local(src_p), PaneLocation::Local(dst_p)) =
                        (&self.left_pane.location, &self.right_pane.location)
                    {
                        let src_s = src_p.to_string_lossy().to_uppercase();
                        let dst_s = dst_p.to_string_lossy().to_uppercase();
                        let src_drv = self.drives.iter().find(|d| src_s.starts_with(&format!("{}:", d.letter)));
                        let dst_drv = self.drives.iter().find(|d| dst_s.starts_with(&format!("{}:", d.letter)));
                        match (src_drv, dst_drv) {
                            (Some(sd), Some(dd)) => {
                                let src_is_hdd = matches!(sd.hardware.media_class, MediaClass::Hdd)
                                    || (matches!(sd.hardware.media_class, MediaClass::UsbExternal)
                                        && sd.hardware.incurs_seek_penalty != Some(false));
                                let dst_is_ssd = matches!(
                                    dd.hardware.media_class,
                                    MediaClass::NvmeSsd | MediaClass::SataSsd
                                );
                                let diff_disk = match (sd.hardware.physical_disk_id, dd.hardware.physical_disk_id) {
                                    (Some(a), Some(b)) => a != b,
                                    _ => sd.letter != dd.letter,
                                };
                                src_is_hdd && dst_is_ssd && diff_disk
                            }
                            _ => false,
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };
                if show_hdd_to_ssd_hint {
                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(54, 43, 24))
                        .rounding(6.0)
                        .stroke(egui::Stroke::new(1.0_f32, egui::Color32::from_rgb(245, 158, 11)))
                        .inner_margin(8.0)
                        .show(ui, |ui| {
                            ui.horizontal_wrapped(|ui| {
                                ui.label(
                                    egui::RichText::new("💾 Перенос с жёсткого диска на SSD:")
                                        .strong()
                                        .color(egui::Color32::from_rgb(253, 224, 71)),
                                );
                                if ui.button("Включить щадящий режим Старый HDD -> SSD").clicked() {
                                    self.profile = IntegrityProfile::HddRescueToSsd;
                                    self.op = TransferOp::Copy;
                                    self.set_toast(
                                        "💾 Включён щадящий режим Старый HDD -> SSD (1 поток по LCN, Read-Only для HDD, спасение битых секторов)",
                                        false,
                                    );
                                }
                            });
                        });
                    ui.add_space(6.0);
                }

                // Action launch bar between panels
                egui::Frame::none()
                    .fill(egui::Color32::from_rgb(34, 39, 48))
                    .rounding(8.0)
                    .inner_margin(8.0)
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let selected_count = self.left_pane.selected.len();
                            let btn_text = match self.op {
                                TransferOp::Copy => format!(
                                    "🚀 СКОПИРОВАТЬ ВЫБРАННОЕ ({selected_count}) ➡"
                                ),
                                TransferOp::Move => format!(
                                    "✂ ПЕРЕМЕСТИТЬ БЕЗОПАСНО ({selected_count}) ➡"
                                ),
                            };
                            let btn_fill = match self.op {
                                TransferOp::Copy => egui::Color32::from_rgb(37, 99, 235),
                                TransferOp::Move => egui::Color32::from_rgb(217, 119, 6),
                            };
                            let btn = egui::Button::new(
                                egui::RichText::new(btn_text)
                                    .size(14.5)
                                    .strong()
                                    .color(egui::Color32::WHITE),
                            )
                            .fill(btn_fill)
                            .min_size(egui::vec2(290.0, 32.0));

                            if ui.add(btn).clicked() {
                                self.launch_selected_transfer();
                            }

                            ui.separator();
                            let split_active = self.auto_split_categories;
                            ui.checkbox(
                                &mut self.auto_split_categories,
                                egui::RichText::new("📂 Авто-раскладка (Фото / Видео / Скриншоты / Записи экрана)")
                                    .strong()
                                    .color(if split_active {
                                        egui::Color32::from_rgb(74, 222, 128)
                                    } else {
                                        egui::Color32::from_rgb(229, 231, 235)
                                    }),
                            )
                            .on_hover_text("Автоматически создаст в Приёмнике отдельные папки «Фото», «Видео», «Скриншоты», «Записи экрана»");

                            if !self.auto_split_categories {
                                ui.label(
                                    egui::RichText::new(
                                        "💡 Или перетащите файлы из Проводника",
                                    )
                                    .color(egui::Color32::from_rgb(156, 163, 175))
                                    .size(12.0),
                                );
                            }
                        });
                    });
                ui.add_space(8.0);

                ui.columns(2, |cols| {
                    self.render_pane(&mut cols[0], true);
                    self.render_pane(&mut cols[1], false);
                });
            });

        if self.show_wifi_modal {
            self.render_wifi_modal(ctx);
        }

        if self.show_adb_help {
            egui::Window::new("⚡ Как включить Турбо-режим Android (ADB)")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.label("1. На смартфоне откройте Настройки → О телефоне.");
                    ui.label("2. Нажмите 7 раз на «Номер сборки» (или «Версия MIUI/OS»), чтобы стать разработчиком.");
                    ui.label("3. Откройте Настройки → Для разработчиков → включите «Отладка по USB».");
                    ui.label("4. Подключите кабель и нажмите «Разрешить» на экране телефона.");
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(
                            "Что это даёт: мелкие фото передаются единым пакетом в разы быстрее MTP, а на каждый файл проверяется SHA-256 прямо внутри телефона!",
                        )
                        .color(egui::Color32::from_rgb(74, 222, 128)),
                    );
                    ui.add_space(8.0);
                    if ui.button("Понятно").clicked() {
                        self.show_adb_help = false;
                    }
                });
        }

        if self.show_new_folder_modal {
            egui::Window::new("Создать папку в Приёмнике")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.text_edit_singleline(&mut self.new_folder_name);
                    ui.horizontal(|ui| {
                        if ui.button("Создать").clicked() {
                            if let PaneLocation::Local(ref dir) = self.right_pane.location {
                                let target = dir.join(self.new_folder_name.trim());
                                match fs::create_dir_all(&target) {
                                    Ok(()) => {
                                        self.right_pane.location = PaneLocation::Local(target);
                                        self.right_pane.refresh();
                                        self.show_new_folder_modal = false;
                                    }
                                    Err(e) => {
                                        self.set_toast(format!("Ошибка создания папки: {e}"), true);
                                    }
                                }
                            }
                        }
                        if ui.button("Отмена").clicked() {
                            self.show_new_folder_modal = false;
                        }
                    });
                });
        }
        if let Some(ref mut demo) = self.demo_state {
            let mut captured: Option<std::sync::Arc<egui::ColorImage>> = None;
            ctx.input(|i| {
                for ev in &i.raw.events {
                    if let egui::Event::Screenshot { image, .. } = ev {
                        captured = Some(std::sync::Arc::clone(image));
                    }
                }
            });
            if let Some(img) = captured {
                let fname = match demo.step {
                    0 => "raw-main.ppm",
                    1 => "raw-wifi.ppm",
                    2 => "raw-split.ppm",
                    _ => "raw-hdd.ppm",
                };
                save_color_image_ppm(&demo.out_dir.join(fname), &img);
                demo.step += 1;
                demo.frame_wait = 0;
                demo.requested = false;
                if demo.step == 1 {
                    self.show_wifi_modal = true;
                } else if demo.step == 2 {
                    self.show_wifi_modal = false;
                    self.op = TransferOp::Move;
                    self.profile = IntegrityProfile::ParanoidNoCache;
                    self.left_pane.category_filter = CategoryFilter::Only(MediaCategory::Screenshot);
                    self.left_pane.retain_matching_selected();
                    self.left_pane.select_all_visible();
                    if let Some(first) = demo.jobs.first_mut() {
                        first.phase = JobPhase::Completed;
                        first.done_files = 2;
                        first.total_files = 2;
                        first.verified_files = 2;
                        first.total_bytes = 2_730_000;
                        first.done_bytes = 2_730_000;
                        first.speed_bps = 0.0;
                        first.eta_seconds = None;
                        first.title = "Перемещение -> Скриншоты (Смартфон)".into();
                        first.current_file = "Скриншоты/Screenshot_02.png".into();
                    }
                    demo.jobs.truncate(1);
                } else if demo.step == 3 {
                    self.show_wifi_modal = false;
                    self.op = TransferOp::Copy;
                    self.profile = IntegrityProfile::HddRescueToSsd;
                    self.auto_split_categories = false;
                    let left_hdd_items = vec![
                        PaneItem { name: "Docs".into(), path_or_id: r"E:\Старый_Диск\Docs".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
                        PaneItem { name: "Family_Archive.zip".into(), path_or_id: r"E:\Старый_Диск\Family_Archive.zip".into(), is_dir: false, size: 1_420_000_000, modified: "".into(), category: MediaCategory::Other },
                        PaneItem { name: "Home_Video_01.mp4".into(), path_or_id: r"E:\Старый_Диск\Home_Video_01.mp4".into(), is_dir: false, size: 2_150_000_000, modified: "".into(), category: MediaCategory::Video },
                        PaneItem { name: "Photos_Backup.tar".into(), path_or_id: r"E:\Старый_Диск\Photos_Backup.tar".into(), is_dir: false, size: 860_000_000, modified: "".into(), category: MediaCategory::Other },
                    ];
                    let left_hdd_selected: HashSet<String> = left_hdd_items.iter().map(|i| i.path_or_id.clone()).collect();
                    self.left_pane = FilePaneState {
                        location: PaneLocation::Local(PathBuf::from(r"E:\Старый_Диск")),
                        items: left_hdd_items,
                        selected: left_hdd_selected,
                        filter: String::new(),
                        category_filter: CategoryFilter::All,
                        path_input: r"E:\Старый_Диск".into(),
                        last_error: None,
                        last_clicked_idx: None,
                    };
                    self.right_pane.items = vec![
                        PaneItem { name: "Docs".into(), path_or_id: r"D:\Архив\Docs".into(), is_dir: true, size: 0, modified: "".into(), category: MediaCategory::Other },
                        PaneItem { name: "Family_Archive.zip".into(), path_or_id: r"D:\Архив\Family_Archive.zip".into(), is_dir: false, size: 1_420_000_000, modified: "".into(), category: MediaCategory::Other },
                        PaneItem { name: "Home_Video_01.mp4".into(), path_or_id: r"D:\Архив\Home_Video_01.mp4".into(), is_dir: false, size: 2_150_000_000, modified: "".into(), category: MediaCategory::Video },
                        PaneItem { name: "Photos_Backup.tar".into(), path_or_id: r"D:\Архив\Photos_Backup.tar".into(), is_dir: false, size: 860_000_000, modified: "".into(), category: MediaCategory::Other },
                        PaneItem { name: "_ОТЧЁТ_МИГРАЦИИ_HDD.txt".into(), path_or_id: r"D:\Архив\_ОТЧЁТ_МИГРАЦИИ_HDD.txt".into(), is_dir: false, size: 2_480, modified: "".into(), category: MediaCategory::Other },
                    ];
                    if let Some(first) = demo.jobs.first_mut() {
                        first.title = "Копирование -> Старый_Диск (E: [HDD] -> D: [SSD])".into();
                        first.op = TransferOp::Copy;
                        first.profile = IntegrityProfile::HddRescueToSsd;
                        first.phase = JobPhase::Completed;
                        first.total_files = 842;
                        first.done_files = 842;
                        first.verified_files = 842;
                        first.salvaged_files = 1;
                        first.damaged_bytes = 4096;
                        first.total_bytes = 4_430_000_000;
                        first.done_bytes = 4_430_000_000;
                        first.speed_bps = 0.0;
                        first.eta_seconds = None;
                        first.current_file = "Home_Video_01.mp4".into();
                    }
                    demo.jobs.truncate(1);
                } else {
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
            } else if !demo.requested {
                demo.frame_wait += 1;
                if demo.frame_wait >= 10 {
                    demo.requested = true;
                    ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot);
                }
            }
            ctx.request_repaint();
        }
    }
}

fn save_color_image_ppm(path: &std::path::Path, img: &egui::ColorImage) {
    use std::io::Write;
    let [w, h] = img.size;
    if let Ok(mut f) = fs::File::create(path) {
        let _ = write!(f, "P6\n{w} {h}\n255\n");
        let mut rgb = Vec::with_capacity(w * h * 3);
        for p in &img.pixels {
            rgb.push(p.r());
            rgb.push(p.g());
            rgb.push(p.b());
        }
        let _ = f.write_all(&rgb);
    }
}

impl FastSafeCopyApp {
    fn render_pane(&mut self, ui: &mut egui::Ui, is_left: bool) {
        let is_demo = self.demo_state.is_some();
        let drives = self.drives.clone();
        let phones = self.phones.clone();
        let wifi_phones = self.wifi_hub.online_phones();
        let pane = if is_left {
            &mut self.left_pane
        } else {
            &mut self.right_pane
        };

        egui::Frame::none()
            .fill(egui::Color32::from_rgb(33, 37, 45))
            .rounding(8.0)
            .inner_margin(10.0)
            .show(ui, |ui| {
                ui.set_min_height(ui.available_height());
                let header_title = if is_left {
                    "📂 ИСТОЧНИК (откуда)"
                } else {
                    "📥 ПРИЁМНИК (куда)"
                };
                ui.horizontal(|ui| {
                    ui.label(
                        egui::RichText::new(header_title)
                            .strong()
                            .size(14.5)
                            .color(egui::Color32::from_rgb(229, 231, 235)),
                    );
                    if !is_left {
                        if let PaneLocation::Local(ref dir) = pane.location {
                            let free_opt = if is_demo {
                                Some(250_u64 * 1024 * 1024 * 1024)
                            } else {
                                get_free_space_for_path(dir)
                            };
                            if let Some(free) = free_opt {
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Свободно: {}",
                                                format_bytes(free)
                                            ))
                                            .color(egui::Color32::from_rgb(134, 239, 172))
                                            .size(12.5),
                                        );
                                    },
                                );
                            }
                        }
                    }
                });
                ui.add_space(4.0);

                // Drive & Phone selector bar
                ui.horizontal_wrapped(|ui| {
                    for d in &drives {
                        let active = matches!(&pane.location, PaneLocation::Local(p) if p.to_string_lossy().to_uppercase().starts_with(&format!("{}:", d.letter)));
                        let label = format!("{}: [{}]", d.letter, d.hardware.media_class.badge_ru());
                        if ui.selectable_label(active, label).clicked() {
                            pane.location = PaneLocation::Local(d.root_path.clone());
                            pane.refresh();
                        }
                    }

                    for ph in &phones {
                        match &ph.backend {
                            PhoneBackendKind::AdbTurbo { serial, authorized } => {
                                let active = matches!(&pane.location, PaneLocation::Adb { serial: s, .. } if s == serial);
                                let tag = if *authorized { "⚡ ADB" } else { "⚠ ADB" };
                                let label = format!("📱 {} [{}]", ph.display_name, tag);
                                if ui.selectable_label(active, label).clicked() {
                                    pane.location = PaneLocation::Adb {
                                        serial: serial.clone(),
                                        model: ph.display_name.clone(),
                                        dir: "/sdcard".to_string(),
                                    };
                                    pane.refresh();
                                }
                            }
                            PhoneBackendKind::MtpWpd { device_id } if is_left => {
                                let active = matches!(&pane.location, PaneLocation::Mtp { device_id: id, .. } if id == device_id);
                                let label = format!("📱 {} [MTP]", ph.display_name);
                                if ui.selectable_label(active, label).clicked() {
                                    pane.location = PaneLocation::Mtp {
                                        device_id: device_id.clone(),
                                        friendly_name: ph.display_name.clone(),
                                        object_id: "DEVICE".to_string(),
                                        breadcrumbs: vec![(
                                            "DEVICE".to_string(),
                                            ph.display_name.clone(),
                                        )],
                                    };
                                    pane.refresh();
                                }
                            }
                            _ => {}
                        }
                    }

                    for wp in &wifi_phones {
                        let active = matches!(&pane.location, PaneLocation::Wifi { device_id: id, .. } if id == &wp.device_id);
                        let label = format!("📱 {} [📶 Wi-Fi]", wp.model);
                        if ui.selectable_label(active, label).clicked() {
                            pane.location = PaneLocation::Wifi {
                                device_id: wp.device_id.clone(),
                                model: wp.model.clone(),
                                ip: wp.ip.clone(),
                                port: wp.agent_port,
                                dir: "/sdcard".to_string(),
                            };
                            pane.refresh();
                        }
                    }
                });

                // Quick phone shortcuts in ADB or Wi-Fi mode
                if let PaneLocation::Adb { serial, model, .. } = pane.location.clone() {
                    ui.horizontal_wrapped(|ui| {
                        for (lbl, target) in [
                            ("📷 Камера", "/sdcard/DCIM/Camera"),
                            ("🎬 Видео", "/sdcard/Movies"),
                            ("⬇ Загрузки", "/sdcard/Download"),
                            ("🖼 Фото", "/sdcard/Pictures"),
                            ("💾 Вся память", "/sdcard"),
                        ] {
                            if ui.small_button(lbl).clicked() {
                                pane.location = PaneLocation::Adb {
                                    serial: serial.clone(),
                                    model: model.clone(),
                                    dir: target.to_string(),
                                };
                                pane.refresh();
                            }
                        }
                        if ui.small_button("📱 Скриншоты").clicked() {
                            let found = adb_backend::pick_existing_adb_dir(
                                &serial,
                                &[
                                    "/sdcard/Pictures/Screenshots",
                                    "/sdcard/DCIM/Screenshots",
                                    "/sdcard/Pictures",
                                ],
                            );
                            pane.location = PaneLocation::Adb {
                                serial: serial.clone(),
                                model: model.clone(),
                                dir: found,
                            };
                            pane.refresh();
                        }
                        if ui.small_button("🎥 Записи экрана").clicked() {
                            let found = adb_backend::pick_existing_adb_dir(
                                &serial,
                                &[
                                    "/sdcard/DCIM/ScreenRecorder",
                                    "/sdcard/Movies/ScreenRecorder",
                                    "/sdcard/Movies",
                                ],
                            );
                            pane.location = PaneLocation::Adb {
                                serial: serial.clone(),
                                model: model.clone(),
                                dir: found,
                            };
                            pane.refresh();
                        }
                    });
                } else if let PaneLocation::Wifi {
                    device_id,
                    model,
                    ip,
                    port,
                    ..
                } = pane.location.clone()
                {
                    ui.horizontal_wrapped(|ui| {
                        for (lbl, target) in [
                            ("📷 Камера", "/sdcard/DCIM/Camera"),
                            ("🎬 Видео", "/sdcard/Movies"),
                            ("⬇ Загрузки", "/sdcard/Download"),
                            ("🖼 Фото", "/sdcard/Pictures"),
                            ("💾 Вся память", "/sdcard"),
                        ] {
                            if ui.small_button(lbl).clicked() {
                                pane.location = PaneLocation::Wifi {
                                    device_id: device_id.clone(),
                                    model: model.clone(),
                                    ip: ip.clone(),
                                    port,
                                    dir: target.to_string(),
                                };
                                pane.refresh();
                            }
                        }
                        if ui.small_button("📱 Скриншоты").clicked() {
                            let found = wifi_protocol::pick_existing_wifi_dir(
                                &ip,
                                port,
                                &[
                                    "/sdcard/Pictures/Screenshots",
                                    "/sdcard/DCIM/Screenshots",
                                    "/sdcard/Pictures",
                                ],
                            );
                            pane.location = PaneLocation::Wifi {
                                device_id: device_id.clone(),
                                model: model.clone(),
                                ip: ip.clone(),
                                port,
                                dir: found,
                            };
                            pane.refresh();
                        }
                        if ui.small_button("🎥 Записи экрана").clicked() {
                            let found = wifi_protocol::pick_existing_wifi_dir(
                                &ip,
                                port,
                                &[
                                    "/sdcard/DCIM/ScreenRecorder",
                                    "/sdcard/Movies/ScreenRecorder",
                                    "/sdcard/Movies",
                                ],
                            );
                            pane.location = PaneLocation::Wifi {
                                device_id: device_id.clone(),
                                model: model.clone(),
                                ip: ip.clone(),
                                port,
                                dir: found,
                            };
                            pane.refresh();
                        }
                    });
                }

                ui.add_space(4.0);
                // Path navigation row
                ui.horizontal(|ui| {
                    if ui.button("⬆").on_hover_text("На уровень вверх").clicked() {
                        pane.go_up();
                    }
                    if ui.button("🔄").on_hover_text("Обновить").clicked() {
                        pane.refresh();
                    }
                    let resp = ui.add(
                        egui::TextEdit::singleline(&mut pane.path_input)
                            .desired_width(ui.available_width() - 95.0),
                    );
                    if resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                        match &mut pane.location {
                            PaneLocation::Local(ref mut p) => {
                                let candidate = PathBuf::from(pane.path_input.trim());
                                if candidate.exists() {
                                    *p = candidate;
                                    pane.refresh();
                                }
                            }
                            PaneLocation::Adb { ref mut dir, .. }
                            | PaneLocation::Wifi { ref mut dir, .. } => {
                                *dir = pane.path_input.trim().to_string();
                                pane.refresh();
                            }
                            PaneLocation::Mtp { .. } => {}
                        }
                    }
                    if is_left {
                        if ui.button("Обзор...").clicked() {
                            if let Some(folder) = rfd::FileDialog::new().pick_folder() {
                                pane.location = PaneLocation::Local(folder);
                                pane.refresh();
                            }
                        }
                    } else if ui.button("📁 +Папка").clicked() {
                        self.show_new_folder_modal = true;
                    }
                });

                // Filter & selection bar
                ui.horizontal(|ui| {
                    ui.label("Фильтр:");
                    ui.add(egui::TextEdit::singleline(&mut pane.filter).desired_width(140.0));
                    if is_left {
                        if ui.small_button("Выбрать всё").clicked() {
                            pane.select_all_visible();
                        }
                        if ui.small_button("Сбросить").clicked() {
                            pane.selected.clear();
                            pane.last_clicked_idx = None;
                        }
                    } else if let PaneLocation::Local(ref dir) = pane.location {
                        if ui.small_button("📂 Открыть в Проводнике").clicked() {
                            let _ = Command::new("explorer")
                                .arg(dir)
                                .creation_flags(CREATE_NO_WINDOW)
                                .spawn();
                        }
                    }
                });

                // Smart Media Category Tabs in Left Pane (Source)
                if is_left {
                    let mut n_all = 0usize;
                    let mut n_photo = 0usize;
                    let mut n_video = 0usize;
                    let mut n_scr = 0usize;
                    let mut n_rec = 0usize;
                    let mut n_other = 0usize;
                    for it in &pane.items {
                        if it.is_dir {
                            continue;
                        }
                        n_all += 1;
                        match it.category {
                            MediaCategory::Photo => n_photo += 1,
                            MediaCategory::Video => n_video += 1,
                            MediaCategory::Screenshot => n_scr += 1,
                            MediaCategory::ScreenRecording => n_rec += 1,
                            MediaCategory::Other => n_other += 1,
                        }
                    }
                    ui.horizontal_wrapped(|ui| {
                        let prev = pane.category_filter;
                        ui.selectable_value(
                            &mut pane.category_filter,
                            CategoryFilter::All,
                            format!("Все ({n_all})"),
                        );
                        ui.selectable_value(
                            &mut pane.category_filter,
                            CategoryFilter::Only(MediaCategory::Photo),
                            format!("📷 Фото ({n_photo})"),
                        );
                        ui.selectable_value(
                            &mut pane.category_filter,
                            CategoryFilter::Only(MediaCategory::Video),
                            format!("🎬 Видео ({n_video})"),
                        );
                        ui.selectable_value(
                            &mut pane.category_filter,
                            CategoryFilter::Only(MediaCategory::Screenshot),
                            format!("📱 Скриншоты ({n_scr})"),
                        );
                        ui.selectable_value(
                            &mut pane.category_filter,
                            CategoryFilter::Only(MediaCategory::ScreenRecording),
                            format!("🎥 Записи экрана ({n_rec})"),
                        );
                        if n_other > 0 {
                            ui.selectable_value(
                                &mut pane.category_filter,
                                CategoryFilter::Only(MediaCategory::Other),
                                format!("📄 Прочее ({n_other})"),
                            );
                        }
                        if pane.category_filter != prev {
                            pane.retain_matching_selected();
                        }
                    });
                }

                if let Some(ref err) = pane.last_error {
                    ui.label(
                        egui::RichText::new(err)
                            .color(egui::Color32::from_rgb(248, 113, 113))
                            .size(12.5),
                    );
                }

                ui.separator();

                let flt = pane.filter.to_lowercase();
                let cat_flt = pane.category_filter;
                let visible_items: Vec<PaneItem> = pane
                    .items
                    .iter()
                    .filter(|item| {
                        (flt.is_empty() || item.name.to_lowercase().contains(&flt))
                            && (!is_left || item.is_dir || cat_flt.matches(item.category))
                    })
                    .cloned()
                    .collect();

                if is_left {
                    let target_ids = pane.visible_target_ids();
                    let target_count = target_ids.len();
                    let all_selected = target_count > 0
                        && target_ids.iter().all(|id| pane.selected.contains(id));
                    let mut master_checked = all_selected;

                    let (sel_count, sel_bytes) = pane
                        .items
                        .iter()
                        .filter(|it| pane.selected.contains(&it.path_or_id))
                        .fold((0usize, 0u64), |(c, b), it| (c + 1, b + it.size));

                    let select_btn_label = match cat_flt {
                        CategoryFilter::All => format!("✅ Выбрать все ({target_count})"),
                        CategoryFilter::Only(c) => {
                            format!("✅ Выбрать все {} ({target_count})", c.folder_ru())
                        }
                    };

                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(38, 44, 54))
                        .rounding(5.0)
                        .inner_margin(egui::Margin::symmetric(6.0, 4.0))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                if ui.checkbox(&mut master_checked, "").changed() {
                                    if master_checked {
                                        pane.select_all_visible();
                                    } else {
                                        for id in &target_ids {
                                            pane.selected.remove(id);
                                        }
                                    }
                                }
                                let btn = egui::Button::new(
                                    egui::RichText::new(select_btn_label)
                                        .strong()
                                        .color(egui::Color32::WHITE),
                                )
                                .fill(if all_selected && target_count > 0 {
                                    egui::Color32::from_rgb(22, 163, 74)
                                } else {
                                    egui::Color32::from_rgb(37, 99, 235)
                                });
                                if ui.add(btn).clicked() {
                                    pane.select_all_visible();
                                }
                                if sel_count > 0 && ui.button(format!("✖ Сбросить ({sel_count})")).clicked() {
                                    pane.selected.clear();
                                    pane.last_clicked_idx = None;
                                }
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let summary = if sel_count > 0 {
                                            format!("Выбрано: {sel_count} • {}", format_bytes(sel_bytes))
                                        } else {
                                            "Ctrl+A / Shift+клик".to_string()
                                        };
                                        ui.label(
                                            egui::RichText::new(summary)
                                                .size(11.5)
                                                .color(if sel_count > 0 {
                                                    egui::Color32::from_rgb(134, 239, 172)
                                                } else {
                                                    egui::Color32::from_rgb(156, 163, 175)
                                                }),
                                        );
                                    },
                                );
                            });
                        });
                    ui.add_space(3.0);
                }

                let mut navigate_to: Option<PaneItem> = None;

                egui::ScrollArea::vertical()
                    .id_salt(if is_left { "left_scroll" } else { "right_scroll" })
                    .max_height(ui.available_height() - 4.0)
                    .show(ui, |ui| {
                        let shift_held = ui.input(|i| i.modifiers.shift);
                        for (vis_idx, item) in visible_items.iter().enumerate() {
                            ui.horizontal(|ui| {
                                if is_left {
                                    let mut checked = pane.selected.contains(&item.path_or_id);
                                    if ui.checkbox(&mut checked, "").changed() {
                                        if shift_held {
                                            if let Some(prev_idx) = pane.last_clicked_idx {
                                                let lo = prev_idx.min(vis_idx);
                                                let hi = prev_idx.max(vis_idx).min(visible_items.len().saturating_sub(1));
                                                for row in &visible_items[lo..=hi] {
                                                    if checked {
                                                        pane.selected.insert(row.path_or_id.clone());
                                                    } else {
                                                        pane.selected.remove(&row.path_or_id);
                                                    }
                                                }
                                            }
                                        }
                                        if checked {
                                            pane.selected.insert(item.path_or_id.clone());
                                        } else {
                                            pane.selected.remove(&item.path_or_id);
                                        }
                                        pane.last_clicked_idx = Some(vis_idx);
                                    }
                                }

                                let icon = if item.is_dir {
                                    "📁"
                                } else {
                                    item.category.icon()
                                };
                                let label = format!("{icon} {}", item.name);
                                let resp = ui.add(
                                    egui::Label::new(
                                        egui::RichText::new(label).color(if item.is_dir {
                                            egui::Color32::from_rgb(147, 197, 253)
                                        } else {
                                            egui::Color32::from_rgb(229, 231, 235)
                                        }),
                                    )
                                    .sense(egui::Sense::click()),
                                );
                                if !item.is_dir {
                                    match item.category {
                                        MediaCategory::Screenshot => {
                                            ui.label(
                                                egui::RichText::new("[Скриншот]")
                                                    .color(egui::Color32::from_rgb(74, 222, 128))
                                                    .size(11.0),
                                            );
                                        }
                                        MediaCategory::ScreenRecording => {
                                            ui.label(
                                                egui::RichText::new("[Запись экрана]")
                                                    .color(egui::Color32::from_rgb(250, 204, 21))
                                                    .size(11.0),
                                            );
                                        }
                                        _ => {}
                                    }
                                }
                                if resp.double_clicked() && item.is_dir {
                                    navigate_to = Some(item.clone());
                                } else if resp.clicked() && is_left {
                                    let now_select = !pane.selected.contains(&item.path_or_id);
                                    if shift_held {
                                        if let Some(prev_idx) = pane.last_clicked_idx {
                                            let lo = prev_idx.min(vis_idx);
                                            let hi = prev_idx.max(vis_idx).min(visible_items.len().saturating_sub(1));
                                            for row in &visible_items[lo..=hi] {
                                                if now_select {
                                                    pane.selected.insert(row.path_or_id.clone());
                                                } else {
                                                    pane.selected.remove(&row.path_or_id);
                                                }
                                            }
                                        }
                                    }
                                    if now_select {
                                        pane.selected.insert(item.path_or_id.clone());
                                    } else {
                                        pane.selected.remove(&item.path_or_id);
                                    }
                                    pane.last_clicked_idx = Some(vis_idx);
                                }

                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if !item.is_dir {
                                            ui.label(
                                                egui::RichText::new(format_bytes(item.size))
                                                    .color(egui::Color32::from_rgb(156, 163, 175))
                                                    .size(12.0),
                                            );
                                        }
                                        if !item.modified.is_empty() {
                                            ui.label(
                                                egui::RichText::new(&item.modified)
                                                    .color(egui::Color32::from_rgb(107, 114, 128))
                                                    .size(11.0),
                                            );
                                        }
                                    },
                                );
                            });
                        }
                    });

                if let Some(target) = navigate_to {
                    match pane.location.clone() {
                        PaneLocation::Local(_) => {
                            pane.location = PaneLocation::Local(PathBuf::from(target.path_or_id));
                            pane.refresh();
                        }
                        PaneLocation::Adb { serial, model, .. } => {
                            pane.location = PaneLocation::Adb {
                                serial,
                                model,
                                dir: target.path_or_id,
                            };
                            pane.refresh();
                        }
                        PaneLocation::Wifi {
                            device_id,
                            model,
                            ip,
                            port,
                            ..
                        } => {
                            pane.location = PaneLocation::Wifi {
                                device_id,
                                model,
                                ip,
                                port,
                                dir: target.path_or_id,
                            };
                            pane.refresh();
                        }
                        PaneLocation::Mtp {
                            device_id,
                            friendly_name,
                            mut breadcrumbs,
                            ..
                        } => {
                            breadcrumbs.push((target.path_or_id.clone(), target.name));
                            pane.location = PaneLocation::Mtp {
                                device_id,
                                friendly_name,
                                object_id: target.path_or_id,
                                breadcrumbs,
                            };
                            pane.refresh();
                        }
                    }
                }
            });
    }

    fn render_bottom_panel(&mut self, ui: &mut egui::Ui, snapshots: &[JobSnapshot]) {
        let primary = snapshots
            .iter()
            .find(|s| {
                matches!(
                    s.phase,
                    JobPhase::Transferring | JobPhase::Verifying | JobPhase::Preparing
                )
            })
            .or_else(|| snapshots.last());

        ui.columns(2, |cols| {
            // Left: Speed Graph & Active Job Telemetry
            cols[0].vertical(|ui| {
                if let Some(job) = primary {
                    let pct = if job.total_bytes > 0 {
                        (job.done_bytes as f32 / job.total_bytes as f32).clamp(0.0, 1.0)
                    } else if job.phase == JobPhase::Completed {
                        1.0
                    } else {
                        0.0
                    };
                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "{} — {:.1}%",
                                job.phase.label_ru(),
                                pct * 100.0
                            ))
                            .strong()
                            .size(14.0)
                            .color(match job.phase {
                                JobPhase::Completed => egui::Color32::from_rgb(74, 222, 128),
                                JobPhase::CompletedWithErrors => {
                                    egui::Color32::from_rgb(248, 113, 113)
                                }
                                JobPhase::Verifying => egui::Color32::from_rgb(250, 204, 21),
                                _ => egui::Color32::from_rgb(56, 189, 248),
                            }),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(
                                egui::RichText::new(format!(
                                    "Скорость: {} (пик: {})",
                                    format_speed(job.speed_bps),
                                    format_speed(job.peak_speed_bps)
                                ))
                                .strong()
                                .color(egui::Color32::from_rgb(125, 211, 252)),
                            );
                        });
                    });

                    ui.add(
                        egui::ProgressBar::new(pct)
                            .desired_height(14.0)
                            .fill(egui::Color32::from_rgb(14, 165, 233)),
                    );

                    self.draw_speed_chart(ui, 64.0);

                    let eta_str = job
                        .eta_seconds
                        .map(|s| format!("{:02}:{:02}", s / 60, s % 60))
                        .unwrap_or_else(|| "--:--".to_string());
                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "Файл: {} | Проверено: {}/{} | Объём: {} / {} | Осталось: ~{}",
                                if job.current_file.is_empty() {
                                    "-"
                                } else {
                                    &job.current_file
                                },
                                job.verified_files,
                                job.total_files,
                                format_bytes(job.done_bytes),
                                format_bytes(job.total_bytes),
                                eta_str
                            ))
                            .size(12.0)
                            .color(egui::Color32::from_rgb(209, 213, 219)),
                        );
                    });
                    if job.salvaged_files > 0 {
                        ui.label(
                            egui::RichText::new(format!(
                                "♻ Частично спасено (обход битых секторов): {} файл. ({}) — см. _ОТЧЁТ_МИГРАЦИИ_HDD.txt",
                                job.salvaged_files,
                                format_bytes(job.damaged_bytes)
                            ))
                            .size(12.0)
                            .color(egui::Color32::from_rgb(250, 204, 21)),
                        );
                    }
                } else {
                    ui.label(
                        egui::RichText::new("Нет активных задач — выберите файлы и нажмите «Скопировать» или «Переместить»")
                            .color(egui::Color32::from_rgb(156, 163, 175)),
                    );
                    self.draw_speed_chart(ui, 82.0);
                }
            });

            // Right: Smart Queue List
            cols[1].vertical(|ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        egui::RichText::new(format!("📋 Умная очередь дисков ({})", snapshots.len()))
                            .strong()
                            .size(14.0),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Очистить завершённые").clicked() {
                            self.scheduler.clear_finished();
                        }
                    });
                });
                ui.separator();

                egui::ScrollArea::vertical()
                    .id_salt("queue_scroll")
                    .max_height(ui.available_height())
                    .show(ui, |ui| {
                        for job in snapshots.iter().rev() {
                            egui::Frame::none()
                                .fill(egui::Color32::from_rgb(31, 36, 45))
                                .rounding(6.0)
                                .inner_margin(6.0)
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        ui.label(egui::RichText::new(&job.title).strong());
                                        let badge = job
                                            .wait_reason
                                            .as_deref()
                                            .unwrap_or_else(|| job.phase.label_ru());
                                        ui.label(
                                            egui::RichText::new(format!("[{badge}]"))
                                                .size(12.0)
                                                .color(egui::Color32::from_rgb(147, 197, 253)),
                                        );
                                    });
                                    ui.horizontal(|ui| {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Файлов: {}/{} | Ошибок: {} | Ср. скорость: {}",
                                                job.done_files,
                                                job.total_files,
                                                job.failed_files,
                                                format_speed(job.avg_speed_bps)
                                            ))
                                            .size(12.0)
                                            .color(egui::Color32::from_rgb(156, 163, 175)),
                                        );
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                if matches!(
                                                    job.phase,
                                                    JobPhase::Transferring
                                                        | JobPhase::Verifying
                                                        | JobPhase::QueuedWaiting
                                                        | JobPhase::Paused
                                                ) {
                                                    if ui.small_button("✖").clicked() {
                                                        self.scheduler.cancel_job(&job.id);
                                                    }
                                                }
                                                if job.phase == JobPhase::QueuedWaiting {
                                                    if ui.small_button("⚡ Сейчас").clicked() {
                                                        self.scheduler.force_start_job(&job.id);
                                                    }
                                                } else if job.phase == JobPhase::Paused {
                                                    if ui.small_button("▶").clicked() {
                                                        self.scheduler.resume_job(&job.id);
                                                    }
                                                } else if matches!(
                                                    job.phase,
                                                    JobPhase::Transferring | JobPhase::Verifying
                                                ) {
                                                    if ui.small_button("⏸").clicked() {
                                                        self.scheduler.pause_job(&job.id);
                                                    }
                                                }
                                            },
                                        );
                                    });

                                    if job.salvaged_files > 0 {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "♻ Частично спасено (обход битых секторов): {} файл. ({}) — см. _ОТЧЁТ_МИГРАЦИИ_HDD.txt",
                                                job.salvaged_files,
                                                format_bytes(job.damaged_bytes)
                                            ))
                                            .size(11.5)
                                            .color(egui::Color32::from_rgb(250, 204, 21)),
                                        );
                                    }

                                    if !job.errors.is_empty() {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "⚠ {}",
                                                job.errors.first().map(String::as_str).unwrap_or("")
                                            ))
                                            .size(11.5)
                                            .color(egui::Color32::from_rgb(248, 113, 113)),
                                        );
                                    }
                                });
                            ui.add_space(4.0);
                        }
                    });
            });
        });
    }

    fn draw_speed_chart(&self, ui: &mut egui::Ui, height: f32) {
        let width = ui.available_width();
        let (rect, _) = ui.allocate_exact_size(egui::vec2(width, height), egui::Sense::hover());
        let painter = ui.painter_at(rect);

        painter.rect_filled(rect, 4.0, egui::Color32::from_rgb(18, 21, 26));
        painter.rect_stroke(
            rect,
            4.0,
            egui::Stroke::new(1.0_f32, egui::Color32::from_rgb(48, 54, 65)),
        );

        // Subtle gridlines
        for frac in [0.25, 0.5, 0.75] {
            let y = rect.bottom() - rect.height() * frac;
            painter.line_segment(
                [egui::pos2(rect.left(), y), egui::pos2(rect.right(), y)],
                egui::Stroke::new(0.6_f32, egui::Color32::from_rgb(38, 43, 52)),
            );
        }

        let max_val = self
            .speed_history
            .iter()
            .copied()
            .fold(10.0 * 1024.0 * 1024.0_f64, f64::max);
        let len = self.speed_history.len().max(2);

        let mut pts = Vec::with_capacity(len);
        for (idx, &val) in self.speed_history.iter().enumerate() {
            let x = rect.left() + (idx as f32 / (len - 1) as f32) * rect.width();
            let norm = (val / max_val).clamp(0.0, 1.0) as f32;
            let y = rect.bottom() - norm * (rect.height() - 6.0) - 2.0;
            pts.push(egui::pos2(x, y));
        }

        // Fill bars/area under the curve
        for win in pts.windows(2) {
            let p0 = win[0];
            let p1 = win[1];
            let poly = vec![
                p0,
                p1,
                egui::pos2(p1.x, rect.bottom() - 1.0),
                egui::pos2(p0.x, rect.bottom() - 1.0),
            ];
            painter.add(egui::Shape::convex_polygon(
                poly,
                egui::Color32::from_rgba_unmultiplied(56, 189, 248, 55),
                egui::Stroke::NONE,
            ));
        }
        painter.add(egui::Shape::line(
            pts,
            egui::Stroke::new(2.0_f32, egui::Color32::from_rgb(56, 189, 248)),
        ));
    }

    fn render_wifi_modal(&mut self, ctx: &egui::Context) {
        let is_demo = self.demo_state.is_some();
        let mut open = self.show_wifi_modal;
        let mut toast_to_set: Option<(String, bool)> = None;

        egui::Window::new("📶 Wi-Fi Турбо — передача быстрее USB 2.0")
            .open(&mut open)
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, egui::vec2(0.0, 0.0))
            .frame(
                egui::Frame::window(&ctx.style())
                    .fill(egui::Color32::from_rgb(22, 26, 33))
                    .stroke(egui::Stroke::new(1.5_f32, egui::Color32::from_rgb(56, 189, 248))),
            )
            .default_width(580.0)
            .show(ctx, |ui| {
                ui.label(
                    egui::RichText::new(
                        "Передавайте папки и видео по Wi-Fi со скоростью 60–150+ МБ/с и проверкой SHA-256 + BLAKE3.",
                    )
                    .color(egui::Color32::from_rgb(209, 213, 219)),
                );
                ui.add_space(6.0);

                if self.selected_wifi_ip_idx >= self.wifi_ips.len() {
                    self.selected_wifi_ip_idx = 0;
                }
                let selected_label = self
                    .wifi_ips
                    .get(self.selected_wifi_ip_idx)
                    .map(|x| x.label_ru.clone())
                    .unwrap_or_else(|| "127.0.0.1".to_string());

                ui.horizontal(|ui| {
                    ui.label("Сетевой канал:");
                    egui::ComboBox::from_id_salt("wifi_ip_combo")
                        .selected_text(selected_label)
                        .width(370.0)
                        .show_ui(ui, |ui| {
                            for (idx, item) in self.wifi_ips.iter().enumerate() {
                                ui.selectable_value(&mut self.selected_wifi_ip_idx, idx, &item.label_ru);
                            }
                        });
                });

                let ip_str = self
                    .wifi_ips
                    .get(self.selected_wifi_ip_idx)
                    .map(|x| x.ip.to_string())
                    .unwrap_or_else(|| "127.0.0.1".to_string());
                let qr_url = format!(
                    "http://{ip_str}:{WEB_PORT}/?t={}&fp={FSCT_PORT}",
                    self.wifi_hub.session_token
                );

                if self
                    .qr_cache
                    .as_ref()
                    .map(|(u, _)| u != &qr_url)
                    .unwrap_or(true)
                {
                    if let Some(m) = build_qr_matrix(&qr_url) {
                        self.qr_cache = Some((qr_url.clone(), m));
                    }
                }

                ui.add_space(8.0);
                ui.horizontal(|ui| {
                    if let Some((_, ref qr)) = self.qr_cache {
                        let size_px = 190.0_f32;
                        let (rect, _) =
                            ui.allocate_exact_size(egui::vec2(size_px, size_px), egui::Sense::hover());
                        let painter = ui.painter_at(rect);
                        painter.rect_filled(rect, 6.0, egui::Color32::WHITE);
                        let pad = 10.0_f32;
                        let cell = (size_px - pad * 2.0) / qr.width as f32;
                        for y in 0..qr.width {
                            for x in 0..qr.width {
                                if qr.modules[y * qr.width + x] {
                                    let r = egui::Rect::from_min_size(
                                        egui::pos2(
                                            rect.left() + pad + x as f32 * cell,
                                            rect.top() + pad + y as f32 * cell,
                                        ),
                                        egui::vec2(cell + 0.35, cell + 0.35),
                                    );
                                    painter.rect_filled(r, 0.0, egui::Color32::BLACK);
                                }
                            }
                        }
                    }

                    ui.vertical(|ui| {
                        ui.label(
                            egui::RichText::new("Как подключить телефон (2 способа):")
                                .strong()
                                .color(egui::Color32::from_rgb(56, 189, 248)),
                        );
                        ui.label("1. Наведите камеру телефона на QR-код: откроется веб-страница для мгновенной отправки файлов и скачивания FastSafeCopy.apk.");
                        ui.label("2. Либо откройте установленный FastSafeCopy на телефоне — ПК и смартфон найдут друг друга автоматически!");
                        ui.add_space(4.0);
                        let display_qr_url = if is_demo {
                            format!("http://192.168.•••.•••:{WEB_PORT}/?t=••••••••&fp={FSCT_PORT}")
                        } else {
                            qr_url.clone()
                        };
                        ui.label(
                            egui::RichText::new(format!("Адрес: {display_qr_url}"))
                                .monospace()
                                .size(11.5)
                                .color(egui::Color32::from_rgb(134, 239, 172)),
                        );
                        ui.label(
                            egui::RichText::new(format!(
                                "Токен: {} | Входящая папка: {}",
                                self.wifi_hub.session_token,
                                self.wifi_hub.active_dest_dir.lock().unwrap().display()
                            ))
                            .size(11.5)
                            .color(egui::Color32::from_rgb(156, 163, 175)),
                        );
                        let apk_found = locate_apk_file().is_some();
                        ui.label(
                            egui::RichText::new(if apk_found {
                                "✅ Раздача FastSafeCopy.apk по QR готова"
                            } else {
                                "⚠ FastSafeCopy.apk не найден (веб-режим работает)"
                            })
                            .size(11.5)
                            .color(if apk_found {
                                egui::Color32::from_rgb(74, 222, 128)
                            } else {
                                egui::Color32::from_rgb(250, 204, 21)
                            }),
                        );
                    });
                });

                ui.add_space(8.0);
                ui.separator();
                ui.horizontal_wrapped(|ui| {
                    if ui.button("🚀 Прямой 5 ГГц Хотспот Windows").clicked() {
                        open_mobile_hotspot_settings();
                    }
                    if ui.button("🛡 Разрешить в Брандмауэре").clicked() {
                        match ensure_firewall_rule_elevated() {
                            Ok(()) => toast_to_set = Some(("Правило Брандмауэра Windows добавлено!".into(), false)),
                            Err(e) => toast_to_set = Some((format!("{e:#}"), true)),
                        }
                    }
                    if ui.button("🔄 Обновить IP и поиск").clicked() {
                        self.wifi_ips = enumerate_local_ipv4s();
                        broadcast_discover_once(DISCOVERY_PORT);
                    }
                    let adb_serial = self.phones.iter().find_map(|p| match &p.backend {
                        PhoneBackendKind::AdbTurbo { serial, authorized: true } => Some(serial.clone()),
                        _ => None,
                    });
                    if let Some(serial) = adb_serial {
                        if ui.button("📲 Установить APK по USB").clicked() {
                            match install_apk_via_adb(&serial) {
                                Ok(msg) => toast_to_set = Some((msg, false)),
                                Err(e) => toast_to_set = Some((format!("{e:#}"), true)),
                            }
                        }
                    }
                });

                let online = self.wifi_hub.online_phones();
                ui.add_space(6.0);
                if online.is_empty() {
                    ui.label(
                        egui::RichText::new("Ожидание отклика приложения FastSafeCopy на смартфоне... (либо пользуйтесь браузером по QR)")
                            .color(egui::Color32::from_rgb(156, 163, 175))
                            .size(12.0),
                    );
                } else {
                    for wp in online {
                        let line = if is_demo {
                            format!(
                                "✅ Онлайн: {} (Wi-Fi) — доступен в панелях Источник/Приёмник",
                                wp.model
                            )
                        } else {
                            format!(
                                "✅ Онлайн: {} ({}:{}) — доступен в панелях Источник/Приёмник",
                                wp.model, wp.ip, wp.agent_port
                            )
                        };
                        ui.label(
                            egui::RichText::new(line)
                                .color(egui::Color32::from_rgb(74, 222, 128)),
                        );
                    }
                }
            });

        self.show_wifi_modal = open;
        if let Some((msg, err)) = toast_to_set {
            self.set_toast(msg, err);
        }
    }
}

fn configure_fonts_and_style(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    let prop_candidates = [
        r"C:\Windows\Fonts\segoeui.ttf",
        r"C:\Windows\Fonts\arial.ttf",
    ];
    for p in prop_candidates {
        if let Ok(bytes) = fs::read(p) {
            fonts
                .font_data
                .insert("win_ui".to_string(), egui::FontData::from_owned(bytes));
            fonts
                .families
                .entry(egui::FontFamily::Proportional)
                .or_default()
                .insert(0, "win_ui".to_string());
            break;
        }
    }
    if let Ok(bytes) = fs::read(r"C:\Windows\Fonts\consola.ttf") {
        fonts
            .font_data
            .insert("win_mono".to_string(), egui::FontData::from_owned(bytes));
        fonts
            .families
            .entry(egui::FontFamily::Monospace)
            .or_default()
            .insert(0, "win_mono".to_string());
    }
    ctx.set_fonts(fonts);

    let mut visuals = egui::Visuals::dark();
    visuals.window_rounding = 8.0.into();
    visuals.window_fill = egui::Color32::from_rgb(24, 28, 35);
    visuals.widgets.inactive.bg_fill = egui::Color32::from_rgb(42, 48, 58);
    visuals.widgets.hovered.bg_fill = egui::Color32::from_rgb(55, 64, 78);
    visuals.selection.bg_fill = egui::Color32::from_rgb(37, 99, 235);
    ctx.set_visuals(visuals);
}
