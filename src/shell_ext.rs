use anyhow::{Context, Result};
use windows::core::PCWSTR;
use windows::Win32::System::Registry::{
    RegCloseKey, RegCreateKeyExW, RegDeleteTreeW, RegOpenKeyExW, RegSetValueExW, HKEY,
    HKEY_CURRENT_USER, KEY_READ, KEY_WRITE, REG_OPTION_NON_VOLATILE, REG_SZ,
};

const STAGE_KEY_FILE: &str = r"Software\Classes\*\shell\FastSafeCopyStage";
const STAGE_KEY_DIR: &str = r"Software\Classes\Directory\shell\FastSafeCopyStage";
const COPY_KEY_DIR: &str = r"Software\Classes\Directory\shell\FastSafeCopyCopyHere";
const COPY_KEY_BG: &str = r"Software\Classes\Directory\Background\shell\FastSafeCopyCopyHere";
const MOVE_KEY_DIR: &str = r"Software\Classes\Directory\shell\FastSafeCopyMoveHere";
const MOVE_KEY_BG: &str = r"Software\Classes\Directory\Background\shell\FastSafeCopyMoveHere";

fn to_wide_null(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

fn set_reg_sz(subkey: &str, name: Option<&str>, value: &str) -> Result<()> {
    let subkey_w = to_wide_null(subkey);
    let mut hkey = HKEY::default();
    let status = unsafe {
        RegCreateKeyExW(
            HKEY_CURRENT_USER,
            PCWSTR(subkey_w.as_ptr()),
            0,
            None,
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE,
            None,
            &mut hkey,
            None,
        )
    };
    if status.is_err() {
        anyhow::bail!("Ошибка создания ключа реестра {subkey}: {:?}", status);
    }

    let val_w = to_wide_null(value);
    let bytes = unsafe {
        std::slice::from_raw_parts(val_w.as_ptr() as *const u8, val_w.len() * 2)
    };
    let name_w = name.map(to_wide_null);
    let name_ptr = name_w
        .as_ref()
        .map(|w| PCWSTR(w.as_ptr()))
        .unwrap_or(PCWSTR::null());

    let set_status = unsafe { RegSetValueExW(hkey, name_ptr, 0, REG_SZ, Some(bytes)) };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    if set_status.is_err() {
        anyhow::bail!("Ошибка записи значения реестра {subkey}: {:?}", set_status);
    }
    Ok(())
}

fn delete_reg_tree(subkey: &str) {
    let subkey_w = to_wide_null(subkey);
    unsafe {
        let _ = RegDeleteTreeW(HKEY_CURRENT_USER, PCWSTR(subkey_w.as_ptr()));
    }
}

pub fn is_context_menu_registered() -> bool {
    let subkey_w = to_wide_null(STAGE_KEY_FILE);
    let mut hkey = HKEY::default();
    let ok = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            PCWSTR(subkey_w.as_ptr()),
            0,
            KEY_READ,
            &mut hkey,
        )
    };
    if ok.is_ok() {
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        true
    } else {
        false
    }
}

pub fn register_context_menu() -> Result<()> {
    let exe = std::env::current_exe().context("Не удалось определить путь к exe")?;
    let exe_str = exe.to_string_lossy();
    let icon_val = format!("\"{exe_str}\",0");

    let entries = [
        (
            STAGE_KEY_FILE,
            "FastSafeCopy: Запомнить источник",
            format!("\"{exe_str}\" --stage \"%1\""),
        ),
        (
            STAGE_KEY_DIR,
            "FastSafeCopy: Запомнить источник",
            format!("\"{exe_str}\" --stage \"%1\""),
        ),
        (
            COPY_KEY_DIR,
            "FastSafeCopy: Скопировать сюда (с проверкой)",
            format!("\"{exe_str}\" --copy-here \"%1\""),
        ),
        (
            COPY_KEY_BG,
            "FastSafeCopy: Скопировать сюда (с проверкой)",
            format!("\"{exe_str}\" --copy-here \"%V\""),
        ),
        (
            MOVE_KEY_DIR,
            "FastSafeCopy: Переместить сюда (безопасно)",
            format!("\"{exe_str}\" --move-here \"%1\""),
        ),
        (
            MOVE_KEY_BG,
            "FastSafeCopy: Переместить сюда (безопасно)",
            format!("\"{exe_str}\" --move-here \"%V\""),
        ),
    ];

    for (key, title, cmd) in entries {
        set_reg_sz(key, None, title)?;
        set_reg_sz(key, Some("Icon"), &icon_val)?;
        set_reg_sz(&format!("{key}\\command"), None, &cmd)?;
    }

    Ok(())
}

pub fn unregister_context_menu() {
    for key in [
        STAGE_KEY_FILE,
        STAGE_KEY_DIR,
        COPY_KEY_DIR,
        COPY_KEY_BG,
        MOVE_KEY_DIR,
        MOVE_KEY_BG,
    ] {
        delete_reg_tree(key);
    }
}
