use crate::phone::adb_backend::find_adb_exe;
use anyhow::{anyhow, bail, Result};
use std::os::windows::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;

const CREATE_NO_WINDOW: u32 = 0x0800_0000;

pub fn open_mobile_hotspot_settings() {
    let _ = Command::new("cmd")
        .args(["/c", "start", "ms-settings:network-mobilehotspot"])
        .creation_flags(CREATE_NO_WINDOW)
        .spawn();
}

pub fn ensure_firewall_rule_elevated() -> Result<()> {
    let exe = std::env::current_exe()?;
    let exe_str = exe.to_string_lossy().replace('\'', "''");
    let netsh_cmd = format!(
        "netsh advfirewall firewall delete rule name='FastSafeCopy Wi-Fi' > $null; \
         netsh advfirewall firewall add rule name='FastSafeCopy Wi-Fi' dir=in action=allow program='{exe_str}' enable=yes profile=any"
    );
    let status = Command::new("powershell")
        .args([
            "-NoProfile",
            "-Command",
            &format!(
                "Start-Process powershell -Verb RunAs -Wait -ArgumentList '-NoProfile -ExecutionPolicy Bypass -Command \"{netsh_cmd}\"'"
            ),
        ])
        .creation_flags(CREATE_NO_WINDOW)
        .status()?;
    if !status.success() {
        bail!("Не удалось добавить правило брандмауэра (отменено UAC)");
    }
    Ok(())
}

pub fn locate_apk_file() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("FastSafeCopy.apk"));
        }
    }
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        candidates.push(
            PathBuf::from(local)
                .join("Programs")
                .join("FastSafeCopy")
                .join("FastSafeCopy.apk"),
        );
    }
    if let Ok(profile) = std::env::var("USERPROFILE") {
        candidates.push(PathBuf::from(profile).join("Desktop").join("FastSafeCopy.apk"));
    }
    candidates.push(PathBuf::from(
        "android-app/app/build/outputs/apk/release/app-release.apk",
    ));
    candidates.push(PathBuf::from(
        "android-app/app/build/outputs/apk/debug/app-debug.apk",
    ));

    candidates.into_iter().find(|p| p.is_file())
}

pub fn install_apk_via_adb(serial: &str) -> Result<String> {
    let adb = find_adb_exe().ok_or_else(|| anyhow!("adb.exe не найден"))?;
    let apk = locate_apk_file().ok_or_else(|| anyhow!("Файл FastSafeCopy.apk не найден"))?;
    let out = Command::new(adb)
        .args(["-s", serial, "install", "-r", &apk.to_string_lossy()])
        .creation_flags(CREATE_NO_WINDOW)
        .output()?;
    if !out.status.success() {
        bail!(
            "Ошибка установки APK через ADB: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok("FastSafeCopy.apk установлен на смартфон по USB!".to_string())
}
