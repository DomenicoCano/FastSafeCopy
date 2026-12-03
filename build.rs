use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

fn find_rc_exe() -> Option<PathBuf> {
    let kits_bin = Path::new(r"C:\Program Files (x86)\Windows Kits\10\bin");
    if kits_bin.is_dir() {
        let mut versions: Vec<PathBuf> = std::fs::read_dir(kits_bin)
            .ok()?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        versions.sort();
        versions.reverse();
        for v in versions {
            let cand = v.join("x64").join("rc.exe");
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

fn main() {
    println!("cargo:rerun-if-changed=assets/app.rc");
    println!("cargo:rerun-if-changed=assets/icon.ico");

    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }

    let rc = find_rc_exe().expect("Windows SDK rc.exe не найден для встраивания иконки в .exe");
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let res_path = out_dir.join("app.res");

    let status = Command::new(&rc)
        .args([
            "/nologo",
            "/fo",
            &res_path.to_string_lossy(),
            "assets/app.rc",
        ])
        .status()
        .expect("Не удалось запустить rc.exe");

    assert!(status.success(), "rc.exe завершился с ошибкой: {status}");
    println!("cargo:rustc-link-arg-bins={}", res_path.display());
}
