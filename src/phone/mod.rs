pub mod adb_backend;
pub mod mtp_wpd;

#[derive(Debug, Clone)]
pub enum PhoneBackendKind {
    AdbTurbo {
        serial: String,
        authorized: bool,
    },
    MtpWpd {
        device_id: String,
    },
}

#[derive(Debug, Clone)]
pub struct PhoneDevice {
    pub display_name: String,
    pub subtitle: String,
    pub backend: PhoneBackendKind,
}

#[derive(Debug, Clone)]
pub struct PhoneEntry {
    pub name: String,
    pub path_or_id: String,
    pub is_dir: bool,
    pub size: u64,
    pub modified: String,
}

pub fn discover_phones() -> Vec<PhoneDevice> {
    let mut devices = Vec::new();
    for adb in adb_backend::list_adb_devices() {
        let auth_label = if adb.authorized {
            "⚡ Турбо ADB".to_string()
        } else {
            "⚠ ADB: подтвердите на экране телефона".to_string()
        };
        devices.push(PhoneDevice {
            display_name: adb.model.clone(),
            subtitle: format!("{auth_label} ({})", adb.serial),
            backend: PhoneBackendKind::AdbTurbo {
                serial: adb.serial,
                authorized: adb.authorized,
            },
        });
    }

    for mtp in mtp_wpd::list_mtp_devices() {
        devices.push(PhoneDevice {
            display_name: mtp.friendly_name.clone(),
            subtitle: "🔌 Стандартный MTP (без отладки)".to_string(),
            backend: PhoneBackendKind::MtpWpd {
                device_id: mtp.device_id,
            },
        });
    }
    devices
}
