use fast_safe_copy::engine::disk_transfer::{
    execute_disk_job, plan_disk_transfer, TransferRuntimeHooks,
};
use fast_safe_copy::engine::hdd_rescue::{sort_files_by_physical_lcn, REPORT_FILENAME};
use fast_safe_copy::hardware::disk_probe::query_file_starting_lcn;
use fast_safe_copy::types::{
    ConflictPolicy, DriveHardware, IntegrityProfile, JobLiveCounters, MediaClass, TransferOp,
};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn make_temp_dir(tag: &str) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!("fsc_hdd_rescue_{tag}_{ns}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn fill_pattern(size: usize, seed: u8) -> Vec<u8> {
    let mut out = vec![0u8; size];
    for (i, b) in out.iter_mut().enumerate() {
        let v = ((i as u32).wrapping_mul(31).wrapping_add(seed as u32).wrapping_add((i >> 12) as u32)) as u8;
        // Avoid accidental 0x00 so zero-filled salvaged sectors are strictly distinguishable from original data.
        *b = if v == 0 { 0x5A } else { v };
    }
    out
}

#[test]
fn test_lcn_query_and_physical_order_sorting() {
    let root = make_temp_dir("lcn");
    let src = root.join("src");
    let dst = root.join("dst");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&dst).unwrap();

    // Create a tiny MFT-resident file and multiple 64 KB non-resident files.
    let tiny = src.join("tiny_note.txt");
    fs::write(&tiny, vec![b'A'; 128]).unwrap();

    let mut big_files = Vec::new();
    for i in 0..5 {
        let p = src.join(format!("big_{i}.bin"));
        fs::write(&p, fill_pattern(64 * 1024, (i + 1) as u8)).unwrap();
        big_files.push(p);
    }

    let mut found_lcns = 0usize;
    for p in &big_files {
        if let Some(lcn) = query_file_starting_lcn(p) {
            assert!(lcn < u64::MAX);
            found_lcns += 1;
        }
    }
    assert!(
        found_lcns >= 1,
        "Expected FSCTL_GET_RETRIEVAL_POINTERS to return Starting LCN for 64 KB NTFS files without Admin rights"
    );

    let (mut planned, _, _) = plan_disk_transfer(&[src.clone()], &dst).unwrap();
    let cancel = AtomicBool::new(false);
    sort_files_by_physical_lcn(&mut planned, &cancel);

    assert_eq!(planned.len(), 6);
    assert_eq!(
        planned[0].src.file_name().and_then(|n| n.to_str()),
        Some("tiny_note.txt"),
        "Tiny MFT-resident file should be scheduled before non-resident LCN files"
    );

    let non_resident_lcns: Vec<u64> = planned
        .iter()
        .filter_map(|f| query_file_starting_lcn(&f.src))
        .collect();
    for w in non_resident_lcns.windows(2) {
        assert!(
            w[0] <= w[1],
            "Non-resident files must be sorted in non-decreasing physical LCN order: {:?}",
            non_resident_lcns
        );
    }

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn test_bad_sector_salvage_preserves_healthy_data_and_writes_report() {
    let root = make_temp_dir("salvage");
    let src = root.join("old_hdd");
    let dst = root.join("new_ssd");
    let journal = root.join("journal");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&dst).unwrap();
    fs::create_dir_all(&journal).unwrap();

    let bad_start: u64 = 2_097_152; // 2 MB offset
    let bad_end: u64 = 2_101_248; // 2 MB + 4096 B (one exact 4 KB sector)
    let large_bad_name = "family_video.bin";
    let large_bad_src = src.join(large_bad_name);
    let large_bad_data = fill_pattern(5 * 1024 * 1024, 17);
    fs::write(&large_bad_src, &large_bad_data).unwrap();

    let small_ok_src = src.join("photo_ok.bin");
    let small_ok_data = fill_pattern(100 * 1024, 3);
    fs::write(&small_ok_src, &small_ok_data).unwrap();

    let large_ok_src = src.join("archive_ok.bin");
    let large_ok_data = fill_pattern(3 * 1024 * 1024, 9);
    fs::write(&large_ok_src, &large_ok_data).unwrap();

    let target_bad = large_bad_src.clone();
    let read_fault_hook = Arc::new(move |path: &std::path::Path, offset: u64, len: usize| -> io::Result<()> {
        if path == target_bad.as_path() {
            let end = offset.saturating_add(len as u64);
            if offset < bad_end && end > bad_start {
                return Err(io::Error::from_raw_os_error(23)); // ERROR_CRC
            }
        }
        Ok(())
    });

    let counters = Arc::new(JobLiveCounters::default());
    let hooks = TransferRuntimeHooks {
        read_fault_hook: Some(read_fault_hook),
        journal_base_dir: journal,
        ..Default::default()
    };

    // Deliberately pass TransferOp::Move to verify HddRescueToSsd forces Read-Only on source!
    execute_disk_job(
        "test_hdd_salvage",
        "HDD Salvage Test",
        TransferOp::Move,
        &[src.clone()],
        &dst,
        IntegrityProfile::HddRescueToSsd,
        ConflictPolicy::SafeOverwrite,
        false,
        &counters,
        &hooks,
    )
    .unwrap();

    let dst_root = dst.join("old_hdd");
    let out_bad = fs::read(dst_root.join(large_bad_name)).unwrap();
    let out_small_ok = fs::read(dst_root.join("photo_ok.bin")).unwrap();
    let out_large_ok = fs::read(dst_root.join("archive_ok.bin")).unwrap();

    assert_eq!(out_small_ok, small_ok_data);
    assert_eq!(out_large_ok, large_ok_data);
    assert_eq!(out_bad.len(), large_bad_data.len());
    assert_eq!(
        &out_bad[..bad_start as usize],
        &large_bad_data[..bad_start as usize],
        "Healthy prefix before bad sector must match byte-for-byte"
    );
    assert!(
        out_bad[bad_start as usize..bad_end as usize].iter().all(|&b| b == 0),
        "Unreadable 4 KB sector must be zero-filled"
    );
    assert_eq!(
        &out_bad[bad_end as usize..],
        &large_bad_data[bad_end as usize..],
        "Healthy suffix after bad sector must match byte-for-byte"
    );

    assert_eq!(counters.verified_files.load(Ordering::Relaxed), 3);
    assert_eq!(counters.salvaged_files.load(Ordering::Relaxed), 1);
    assert_eq!(counters.damaged_bytes.load(Ordering::Relaxed), 4096);
    assert_eq!(counters.failed_files.load(Ordering::Relaxed), 0);

    // Read-Only guarantee: source files MUST remain intact despite Move request.
    assert!(large_bad_src.exists(), "Source HDD file must NEVER be deleted in HddRescueToSsd mode");
    assert!(small_ok_src.exists(), "Source HDD file must NEVER be deleted in HddRescueToSsd mode");
    assert!(large_ok_src.exists(), "Source HDD file must NEVER be deleted in HddRescueToSsd mode");

    let report_path = dst.join(REPORT_FILENAME);
    assert!(report_path.exists(), "Migration report must be written on SSD");
    let report = fs::read_to_string(&report_path).unwrap();
    assert!(report.contains(large_bad_name), "Report must list salvaged filename");
    assert!(
        report.contains("4096") || report.contains("4.0"),
        "Report must record damaged sector size, got:\n{report}"
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn test_gentle_skip_identical_does_not_reread_old_hdd() {
    let root = make_temp_dir("skip");
    let src = root.join("old_hdd");
    let dst = root.join("new_ssd");
    let journal = root.join("journal");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&dst).unwrap();
    fs::create_dir_all(&journal).unwrap();

    fs::write(src.join("doc1.bin"), fill_pattern(80 * 1024, 1)).unwrap();
    fs::write(src.join("doc2.bin"), fill_pattern(256 * 1024, 2)).unwrap();

    let counters1 = Arc::new(JobLiveCounters::default());
    let hooks1 = TransferRuntimeHooks {
        journal_base_dir: journal.clone(),
        ..Default::default()
    };
    execute_disk_job(
        "test_skip_1",
        "First Pass",
        TransferOp::Copy,
        &[src.clone()],
        &dst,
        IntegrityProfile::HddRescueToSsd,
        ConflictPolicy::SkipIdentical,
        false,
        &counters1,
        &hooks1,
    )
    .unwrap();
    assert_eq!(counters1.verified_files.load(Ordering::Relaxed), 2);
    assert_eq!(counters1.skipped_files.load(Ordering::Relaxed), 0);

    // Second pass: ANY read attempt against source fails with ERROR_IO_DEVICE!
    let fail_all_reads = Arc::new(|_path: &std::path::Path, _offset: u64, _len: usize| -> io::Result<()> {
        Err(io::Error::from_raw_os_error(1117))
    });
    let counters2 = Arc::new(JobLiveCounters::default());
    let hooks2 = TransferRuntimeHooks {
        read_fault_hook: Some(fail_all_reads),
        journal_base_dir: journal,
        ..Default::default()
    };
    execute_disk_job(
        "test_skip_2",
        "Second Pass Skip",
        TransferOp::Copy,
        &[src.clone()],
        &dst,
        IntegrityProfile::HddRescueToSsd,
        ConflictPolicy::SkipIdentical,
        false,
        &counters2,
        &hooks2,
    )
    .unwrap();

    assert_eq!(counters2.skipped_files.load(Ordering::Relaxed), 2);
    assert_eq!(counters2.verified_files.load(Ordering::Relaxed), 2);
    assert_eq!(counters2.failed_files.load(Ordering::Relaxed), 0);
    assert_eq!(counters2.salvaged_files.load(Ordering::Relaxed), 0);

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn test_usb_external_unknown_seek_penalty_uses_single_thread() {
    let usb_unknown = DriveHardware {
        volume_root: "E:\\".to_string(),
        physical_disk_id: Some(3),
        media_class: MediaClass::UsbExternal,
        bus_type: 7,
        incurs_seek_penalty: None,
    };
    let usb_hdd = DriveHardware {
        volume_root: "F:\\".to_string(),
        physical_disk_id: Some(4),
        media_class: MediaClass::UsbExternal,
        bus_type: 7,
        incurs_seek_penalty: Some(true),
    };
    let usb_ssd = DriveHardware {
        volume_root: "G:\\".to_string(),
        physical_disk_id: Some(5),
        media_class: MediaClass::UsbExternal,
        bus_type: 7,
        incurs_seek_penalty: Some(false),
    };

    assert_eq!(usb_unknown.small_file_threads(), 1);
    assert_eq!(usb_hdd.small_file_threads(), 1);
    assert_eq!(usb_ssd.small_file_threads(), 2);
}
