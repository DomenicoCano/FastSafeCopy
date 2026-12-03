#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use fast_safe_copy::engine::integrity::compute_file_blake3;
use fast_safe_copy::hardware::disk_probe::probe_drives;
use fast_safe_copy::ipc::{load_staged_paths, stage_path, try_send_ipc, IpcCommand};
use fast_safe_copy::shell_ext::register_context_menu;
use fast_safe_copy::types::TransferOp;
use fast_safe_copy::ui::app::FastSafeCopyApp;
use std::path::PathBuf;
use windows::Win32::UI::Shell::{SHChangeNotify, SHCNE_ASSOCCHANGED, SHCNF_IDLIST};

fn refresh_windows_shell_icons() {
    unsafe {
        SHChangeNotify(SHCNE_ASSOCCHANGED, SHCNF_IDLIST, None, None);
    }
}

fn load_window_icon() -> eframe::egui::IconData {
    let rgba = include_bytes!("../assets/icon_64.rgba").to_vec();
    eframe::egui::IconData {
        rgba,
        width: 64,
        height: 64,
    }
}

fn main() -> eframe::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let mut initial_ipc = Vec::new();

    if args.iter().any(|a| a == "--self-test") {
        let drives = probe_drives();
        let tmp = std::env::temp_dir().join("fast_safe_copy_self_test.bin");
        let _ = std::fs::write(&tmp, b"FastSafeCopy-SelfTest-OK");
        let (h, sz) = compute_file_blake3(&tmp).expect("blake3 self-test");
        let _ = std::fs::remove_file(&tmp);
        assert_eq!(sz, 24);
        assert!(!h.to_hex().is_empty());
        assert!(!drives.is_empty());
        println!("SELF_TEST_OK drives={}", drives.len());
        return Ok(());
    }

    if args.iter().any(|a| a == "--install-menu") {
        register_context_menu().expect("Не удалось зарегистрировать контекстное меню");
        refresh_windows_shell_icons();
        println!("MENU_INSTALLED_OK");
        return Ok(());
    }

    if args.iter().any(|a| a == "--refresh-shell") {
        refresh_windows_shell_icons();
        println!("SHELL_REFRESHED_OK");
        return Ok(());
    }

    let mut demo_out_dir: Option<PathBuf> = None;
    if let Some(pos) = args.iter().position(|a| a == "--demo-screenshots") {
        if let Some(dir) = args.get(pos + 1) {
            demo_out_dir = Some(PathBuf::from(dir));
        }
    }

    if args.len() >= 3 {
        let flag = args[1].as_str();
        let target = PathBuf::from(&args[2]);
        match flag {
            "--stage" => {
                if let Ok(paths) = stage_path(target) {
                    let cmd = IpcCommand::FocusAndPreselect { sources: paths };
                    if try_send_ipc(&cmd) {
                        return Ok(());
                    }
                    initial_ipc.push(cmd);
                }
            }
            "--copy-here" | "--move-here" => {
                let op = if flag == "--move-here" {
                    TransferOp::Move
                } else {
                    TransferOp::Copy
                };
                let sources = load_staged_paths();
                if !sources.is_empty() {
                    let cmd = IpcCommand::Enqueue {
                        op,
                        sources,
                        dest_dir: target,
                    };
                    if try_send_ipc(&cmd) {
                        return Ok(());
                    }
                    initial_ipc.push(cmd);
                }
            }
            _ => {}
        }
    }

    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([1240.0, 800.0])
            .with_min_inner_size([960.0, 620.0])
            .with_icon(std::sync::Arc::new(load_window_icon()))
            .with_title("FastSafeCopy — Ускоренное и безошибочное копирование"),
        ..Default::default()
    };

    eframe::run_native(
        "FastSafeCopy",
        options,
        Box::new(move |cc| Ok(Box::new(FastSafeCopyApp::new(cc, initial_ipc, demo_out_dir)))),
    )
}
