use crate::engine::classifier::CategoryFilter;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransferOp {
    Copy,
    Move,
}

impl TransferOp {
    pub fn label_ru(&self) -> &'static str {
        match self {
            TransferOp::Copy => "Копирование",
            TransferOp::Move => "Перемещение",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntegrityProfile {
    /// BLAKE3 during read -> .fscpart -> FlushFileBuffers -> re-read .fscpart & verify BLAKE3.
    StrictBlake3,
    /// Strict + FILE_FLAG_NO_BUFFERING readback + media container sanity check.
    ParanoidNoCache,
    /// .fscpart -> FlushFileBuffers -> exact byte-size verification.
    FastStream,
    /// Single-threaded physical-LCN sequential read from aging HDD + 4 KB bad-sector salvage + SSD BLAKE3 verify + report.
    HddRescueToSsd,
}

impl Default for IntegrityProfile {
    fn default() -> Self {
        Self::StrictBlake3
    }
}

impl IntegrityProfile {
    pub fn label_ru(&self) -> &'static str {
        match self {
            IntegrityProfile::StrictBlake3 => "🛡 Строгий (BLAKE3 + Сброс кэша)",
            IntegrityProfile::ParanoidNoCache => "🔬 Параноидальный (Мимо кэша RAM)",
            IntegrityProfile::FastStream => "⚡ Быстрый (Размер + Сброс кэша)",
            IntegrityProfile::HddRescueToSsd => "🛟 Старый HDD -> SSD (Щадящее спасение)",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictPolicy {
    SkipIdentical,
    AutoRename,
    SafeOverwrite,
}

impl Default for ConflictPolicy {
    fn default() -> Self {
        Self::SkipIdentical
    }
}

impl ConflictPolicy {
    pub fn label_ru(&self) -> &'static str {
        match self {
            ConflictPolicy::SkipIdentical => "Пропускать одинаковые",
            ConflictPolicy::AutoRename => "Авто-переименование",
            ConflictPolicy::SafeOverwrite => "Безопасная перезапись",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaClass {
    NvmeSsd,
    SataSsd,
    UsbExternal,
    Hdd,
    NetworkOrUnknown,
}

impl MediaClass {
    pub fn badge_ru(&self) -> &'static str {
        match self {
            MediaClass::NvmeSsd => "NVMe",
            MediaClass::SataSsd => "SATA SSD",
            MediaClass::UsbExternal => "USB",
            MediaClass::Hdd => "HDD",
            MediaClass::NetworkOrUnknown => "Диск",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriveHardware {
    pub volume_root: String,
    pub physical_disk_id: Option<u32>,
    pub media_class: MediaClass,
    pub bus_type: u32,
    pub incurs_seek_penalty: Option<bool>,
}

impl DriveHardware {
    pub fn small_file_threads(&self) -> usize {
        match self.media_class {
            MediaClass::NvmeSsd => 8,
            MediaClass::SataSsd => 4,
            MediaClass::UsbExternal => {
                if self.incurs_seek_penalty == Some(false) {
                    2
                } else {
                    1
                }
            }
            MediaClass::Hdd => 1,
            MediaClass::NetworkOrUnknown => 2,
        }
    }

    pub fn large_chunk_bytes(&self) -> usize {
        match self.media_class {
            MediaClass::NvmeSsd => 8 * 1024 * 1024,
            _ => 4 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriveInfo {
    pub letter: char,
    pub root_path: PathBuf,
    pub label: String,
    pub fs_name: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub hardware: DriveHardware,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ResourceKey {
    PhysicalDisk(u32),
    Volume(char),
    PhoneUsb(String),
    PhoneWifi(String),
}

impl ResourceKey {
    pub fn label_ru(&self) -> String {
        match self {
            ResourceKey::PhysicalDisk(id) => format!("Физический диск #{id}"),
            ResourceKey::Volume(ch) => format!("Том {ch}:"),
            ResourceKey::PhoneUsb(id) => format!("Смартфон USB {id}"),
            ResourceKey::PhoneWifi(id) => format!("Смартфон Wi-Fi {id}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobPhase {
    Preparing,
    QueuedWaiting,
    Transferring,
    Verifying,
    Paused,
    Completed,
    CompletedWithErrors,
    Cancelled,
}

impl JobPhase {
    pub fn label_ru(&self) -> &'static str {
        match self {
            JobPhase::Preparing => "Подготовка и подсчёт",
            JobPhase::QueuedWaiting => "Ожидание диска",
            JobPhase::Transferring => "Чтение и запись",
            JobPhase::Verifying => "Проверка хеша BLAKE3",
            JobPhase::Paused => "На паузе",
            JobPhase::Completed => "Завершено (0 битых)",
            JobPhase::CompletedWithErrors => "Завершено с ошибками",
            JobPhase::Cancelled => "Отменено",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TransferEndpoint {
    LocalPaths(Vec<PathBuf>),
    LocalDir(PathBuf),
    Adb {
        serial: String,
        model: String,
        paths: Vec<String>,
    },
    AdbDir {
        serial: String,
        model: String,
        dir: String,
    },
    Mtp {
        device_id: String,
        friendly_name: String,
        items: Vec<MtpSourceItem>,
    },
    WifiPhone {
        device_id: String,
        model: String,
        ip: String,
        port: u16,
        paths: Vec<String>,
    },
    WifiPhoneDir {
        device_id: String,
        model: String,
        ip: String,
        port: u16,
        dir: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MtpSourceItem {
    pub object_id: String,
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    #[serde(default)]
    pub parent_hint: String,
}

#[derive(Debug, Clone)]
pub struct JobRequest {
    pub id: String,
    pub title: String,
    pub op: TransferOp,
    pub source: TransferEndpoint,
    pub destination: TransferEndpoint,
    pub profile: IntegrityProfile,
    pub conflict_policy: ConflictPolicy,
    pub resume_from_journal: bool,
    pub category_filter: CategoryFilter,
    pub auto_split_categories: bool,
}

#[derive(Debug)]
pub struct JobLiveCounters {
    pub total_files: AtomicU64,
    pub done_files: AtomicU64,
    pub skipped_files: AtomicU64,
    pub failed_files: AtomicU64,
    pub verified_files: AtomicU64,
    pub salvaged_files: AtomicU64,
    pub damaged_bytes: AtomicU64,
    pub total_bytes: AtomicU64,
    pub done_bytes: AtomicU64,
    pub paused: AtomicBool,
    pub cancelled: AtomicBool,
    pub force_start: AtomicBool,
}

impl Default for JobLiveCounters {
    fn default() -> Self {
        Self {
            total_files: AtomicU64::new(0),
            done_files: AtomicU64::new(0),
            skipped_files: AtomicU64::new(0),
            failed_files: AtomicU64::new(0),
            verified_files: AtomicU64::new(0),
            salvaged_files: AtomicU64::new(0),
            damaged_bytes: AtomicU64::new(0),
            total_bytes: AtomicU64::new(0),
            done_bytes: AtomicU64::new(0),
            paused: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            force_start: AtomicBool::new(false),
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobSnapshot {
    pub id: String,
    pub title: String,
    pub op: TransferOp,
    pub profile: IntegrityProfile,
    pub phase: JobPhase,
    pub wait_reason: Option<String>,
    pub current_file: String,
    pub total_files: u64,
    pub done_files: u64,
    pub skipped_files: u64,
    pub failed_files: u64,
    pub verified_files: u64,
    pub salvaged_files: u64,
    pub damaged_bytes: u64,
    pub total_bytes: u64,
    pub done_bytes: u64,
    pub speed_bps: f64,
    pub avg_speed_bps: f64,
    pub peak_speed_bps: f64,
    pub eta_seconds: Option<u64>,
    pub errors: Vec<String>,
    pub elapsed_secs: f64,
    pub resources: Vec<ResourceKey>,
}

pub type SharedCounters = Arc<JobLiveCounters>;

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;
    let b = bytes as f64;
    if b >= TB {
        format!("{:.2} ТБ", b / TB)
    } else if b >= GB {
        format!("{:.2} ГБ", b / GB)
    } else if b >= MB {
        format!("{:.1} МБ", b / MB)
    } else if b >= KB {
        format!("{:.0} КБ", b / KB)
    } else {
        format!("{} Б", bytes)
    }
}

pub fn format_speed(bps: f64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    if bps >= GB {
        format!("{:.2} ГБ/с", bps / GB)
    } else if bps >= MB {
        format!("{:.1} МБ/с", bps / MB)
    } else if bps >= KB {
        format!("{:.0} КБ/с", bps / KB)
    } else {
        format!("{:.0} Б/с", bps)
    }
}

pub fn wait_if_paused(counters: &JobLiveCounters) -> bool {
    while counters.paused.load(Ordering::Relaxed) {
        if counters.cancelled.load(Ordering::Relaxed) {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(60));
    }
    !counters.cancelled.load(Ordering::Relaxed)
}
