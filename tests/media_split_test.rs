use fast_safe_copy::engine::classifier::{classify_path, CategoryFilter, MediaCategory};
use fast_safe_copy::engine::disk_transfer::{execute_disk_job_filtered, TransferRuntimeHooks};
use fast_safe_copy::engine::integrity::compute_file_blake3;
use fast_safe_copy::types::{ConflictPolicy, IntegrityProfile, JobLiveCounters, TransferOp};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "fsc_media_split_{name}_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn test_media_classifier_accuracy() {
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/IMG_20261125_120001.jpg", "IMG_20261125_120001.jpg"),
        MediaCategory::Photo
    );
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/PXL_2026.dng", "PXL_2026.dng"),
        MediaCategory::Photo
    );
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/VID_20261125.mp4", "VID_20261125.mp4"),
        MediaCategory::Video
    );
    // Screenshot inside mixed Camera folder detected by filename
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/Screenshot_2026-11-26-06-30-11.png", "Screenshot_2026-11-26-06-30-11.png"),
        MediaCategory::Screenshot
    );
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/Снимок экрана 2026.jpg", "Снимок экрана 2026.jpg"),
        MediaCategory::Screenshot
    );
    // Any image inside Screenshots folder is classified as Screenshot even with generic name
    assert_eq!(
        classify_path("/sdcard/Pictures/Screenshots/IMG_0099.jpg", "IMG_0099.jpg"),
        MediaCategory::Screenshot
    );
    // Screen recording inside mixed Camera/Movies folder
    assert_eq!(
        classify_path("/sdcard/DCIM/Camera/Screenrecorder-2020-03-11-00-32-28-391.mp4", "Screenrecorder-2020-03-11-00-32-28-391.mp4"),
        MediaCategory::ScreenRecording
    );
    assert_eq!(
        classify_path("/sdcard/Download/document.pdf", "document.pdf"),
        MediaCategory::Other
    );
}

#[test]
fn test_auto_split_mixed_camera_folder_with_collision_guard() {
    let root = TempDirGuard::new("auto_split");
    let dcim = root.0.join("DCIM");
    let camera = dcim.join("Camera");
    let other_album = dcim.join("OtherAlbum");
    let dest = root.0.join("DestDisk");
    let journal = root.0.join("journal");
    fs::create_dir_all(&camera).unwrap();
    fs::create_dir_all(&other_album).unwrap();
    fs::create_dir_all(&dest).unwrap();

    let p1 = b"camera-photo-bytes-1";
    let p2 = b"other-album-different-bytes-2";
    let v1 = b"camera-video-bytes-3";
    let s1 = b"screenshot-png-bytes-4";
    let r1 = b"screen-recorder-mp4-bytes-5";

    fs::write(camera.join("IMG_001.jpg"), p1).unwrap();
    fs::write(other_album.join("IMG_001.jpg"), p2).unwrap();
    fs::write(camera.join("VID_001.mp4"), v1).unwrap();
    fs::write(camera.join("Screenshot_2026.png"), s1).unwrap();
    fs::write(camera.join("Screenrecorder-2026.mp4"), r1).unwrap();

    let counters = Arc::new(JobLiveCounters::default());
    let hooks = TransferRuntimeHooks {
        journal_base_dir: journal,
        ..Default::default()
    };

    execute_disk_job_filtered(
        "split_job_1",
        "Auto Split Test",
        TransferOp::Move,
        &[dcim.clone()],
        &dest,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SkipIdentical,
        false,
        CategoryFilter::All,
        true,
        &counters,
        &hooks,
    )
    .unwrap();

    assert_eq!(counters.failed_files.load(Ordering::Relaxed), 0);
    assert_eq!(counters.verified_files.load(Ordering::Relaxed), 5);
    assert!(!dcim.exists(), "Исходная DCIM должна быть удалена после Move");
    assert!(!dest.join("DCIM").exists(), "Лишняя папка DCIM не должна создаваться");

    let f1 = dest.join("Фото").join("IMG_001.jpg");
    let f2 = dest.join("Фото").join("IMG_001 (1).jpg");
    let vf = dest.join("Видео").join("VID_001.mp4");
    let sf = dest.join("Скриншоты").join("Screenshot_2026.png");
    let rf = dest.join("Записи экрана").join("Screenrecorder-2026.mp4");

    assert!(f1.exists() && f2.exists(), "Оба фото с одинаковым именем должны сохраниться");
    assert_eq!(compute_file_blake3(&vf).unwrap().0, blake3::hash(v1));
    assert_eq!(compute_file_blake3(&sf).unwrap().0, blake3::hash(s1));
    assert_eq!(compute_file_blake3(&rf).unwrap().0, blake3::hash(r1));
    let mut got_photos = vec![
        compute_file_blake3(&f1).unwrap().0,
        compute_file_blake3(&f2).unwrap().0,
    ];
    got_photos.sort_by_key(|h| h.to_hex().to_string());
    let mut exp_photos = vec![blake3::hash(p1), blake3::hash(p2)];
    exp_photos.sort_by_key(|h| h.to_hex().to_string());
    assert_eq!(got_photos, exp_photos);
}

#[test]
fn test_category_filter_only_screenshots_on_move() {
    let root = TempDirGuard::new("only_screenshots");
    let camera = root.0.join("Camera");
    let dest_screens = root.0.join("OnlyScreenshots");
    let journal = root.0.join("journal");
    fs::create_dir_all(&camera).unwrap();
    fs::create_dir_all(&dest_screens).unwrap();

    fs::write(camera.join("IMG_001.jpg"), b"photo-stay-in-camera").unwrap();
    fs::write(camera.join("VID_001.mp4"), b"video-stay-in-camera").unwrap();
    fs::write(camera.join("Screenshot_1.png"), b"screenshot-must-move").unwrap();

    let counters = Arc::new(JobLiveCounters::default());
    let hooks = TransferRuntimeHooks {
        journal_base_dir: journal,
        ..Default::default()
    };

    execute_disk_job_filtered(
        "filter_scr_1",
        "Only Screenshots",
        TransferOp::Move,
        &[camera.clone()],
        &dest_screens,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SafeOverwrite,
        false,
        CategoryFilter::Only(MediaCategory::Screenshot),
        true,
        &counters,
        &hooks,
    )
    .unwrap();

    assert_eq!(counters.verified_files.load(Ordering::Relaxed), 1);
    assert!(dest_screens.join("Скриншоты").join("Screenshot_1.png").exists());
    assert!(!camera.join("Screenshot_1.png").exists());
    assert!(camera.join("IMG_001.jpg").exists(), "Фото не должно удаляться при фильтре скриншотов!");
    assert!(camera.join("VID_001.mp4").exists(), "Видео не должно удаляться при фильтре скриншотов!");
}
