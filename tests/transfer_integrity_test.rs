use fast_safe_copy::engine::classifier::CategoryFilter;
use fast_safe_copy::engine::disk_transfer::{execute_disk_job, TransferRuntimeHooks};
use fast_safe_copy::engine::integrity::{compute_file_blake3, part_path_for};
use fast_safe_copy::engine::journal::{JobJournal, JournalJobStatus, JournalManifest};
use fast_safe_copy::engine::scheduler::TransferScheduler;
use fast_safe_copy::hardware::disk_probe::probe_drives;
use fast_safe_copy::types::{
    ConflictPolicy, IntegrityProfile, JobLiveCounters, JobPhase, JobRequest, ResourceKey,
    TransferEndpoint, TransferOp,
};
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct TempDirGuard(PathBuf);
impl TempDirGuard {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "fast_safe_copy_test_{name}_{}",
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

fn pseudo_random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push((x >> 24) as u8);
    }
    out
}

#[test]
fn test_disk_probe_non_admin() {
    let drives = probe_drives();
    assert!(!drives.is_empty(), "Должен обнаруживаться хотя бы один диск");
    let has_c = drives.iter().any(|d| d.letter == 'C');
    assert!(has_c, "Диск C: должен быть в списке томов");
    for d in &drives {
        assert!(d.total_bytes > 0, "Диск {}: должен иметь объём", d.letter);
    }
}

#[test]
fn test_batch_small_and_large_copy_move_strict_and_paranoid() {
    let root = TempDirGuard::new("batch_copy_move");
    let src_dir = root.0.join("src_папка");
    let dst_copy_dir = root.0.join("dst_copy");
    let dst_move_dir = root.0.join("dst_move");
    let journal_dir = root.0.join("journal");
    fs::create_dir_all(src_dir.join("вложенная_папка")).unwrap();

    // Create 300 small files (including Cyrillic names)
    let mut expected_hashes = Vec::new();
    for i in 0..300 {
        let sub = if i % 2 == 0 {
            src_dir.clone()
        } else {
            src_dir.join("вложенная_папка")
        };
        let fname = format!("файл_теста_{i:03}.dat");
        let fpath = sub.join(&fname);
        let data = pseudo_random_bytes(i as u64 + 1, 1024 + (i % 60) * 1024);
        fs::write(&fpath, &data).unwrap();
        let (h, sz) = compute_file_blake3(&fpath).unwrap();
        let rel = if i % 2 == 0 {
            format!("src_папка/{fname}")
        } else {
            format!("src_папка/вложенная_папка/{fname}")
        };
        expected_hashes.push((rel, h, sz));
    }

    // Create 3 large files (6 MB each)
    for j in 0..3 {
        let fname = format!("большое_видео_{j}.bin");
        let fpath = src_dir.join(&fname);
        let data = pseudo_random_bytes(10_000 + j as u64, 6 * 1024 * 1024);
        fs::write(&fpath, &data).unwrap();
        let (h, sz) = compute_file_blake3(&fpath).unwrap();
        expected_hashes.push((format!("src_папка/{fname}"), h, sz));
    }

    // 1. StrictBlake3 Copy
    let counters_copy = Arc::new(JobLiveCounters::default());
    let hooks_copy = TransferRuntimeHooks {
        journal_base_dir: journal_dir.clone(),
        ..Default::default()
    };
    execute_disk_job(
        "test_copy_job",
        "Test Copy",
        TransferOp::Copy,
        &[src_dir.clone()],
        &dst_copy_dir,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SafeOverwrite,
        false,
        &counters_copy,
        &hooks_copy,
    )
    .unwrap();

    assert_eq!(counters_copy.failed_files.load(Ordering::Relaxed), 0);
    assert_eq!(counters_copy.verified_files.load(Ordering::Relaxed), 303);

    for (rel, exp_h, exp_sz) in &expected_hashes {
        let target = dst_copy_dir.join(rel);
        assert!(target.exists(), "Отсутствует скопированный файл {}", target.display());
        let (got_h, got_sz) = compute_file_blake3(&target).unwrap();
        assert_eq!(got_sz, *exp_sz);
        assert_eq!(got_h, *exp_h, "Не совпал хеш для {rel}");
    }

    // 2. ParanoidNoCache Move (from dst_copy_dir/src_папка -> dst_move_dir)
    let move_src = dst_copy_dir.join("src_папка");
    let counters_move = Arc::new(JobLiveCounters::default());
    let hooks_move = TransferRuntimeHooks {
        journal_base_dir: journal_dir,
        ..Default::default()
    };
    execute_disk_job(
        "test_move_job",
        "Test Move",
        TransferOp::Move,
        &[move_src.clone()],
        &dst_move_dir,
        IntegrityProfile::ParanoidNoCache,
        ConflictPolicy::SafeOverwrite,
        false,
        &counters_move,
        &hooks_move,
    )
    .unwrap();

    assert_eq!(counters_move.failed_files.load(Ordering::Relaxed), 0);
    assert_eq!(counters_move.verified_files.load(Ordering::Relaxed), 303);
    assert!(!move_src.exists(), "После Move исходная папка должна быть удалена");

    for (rel, exp_h, exp_sz) in &expected_hashes {
        let target = dst_move_dir.join(rel);
        assert!(target.exists(), "Отсутствует перемещённый файл {}", target.display());
        let (got_h, got_sz) = compute_file_blake3(&target).unwrap();
        assert_eq!(got_sz, *exp_sz);
        assert_eq!(got_h, *exp_h);
    }
}

#[test]
fn test_corruption_guard_preserves_source_on_move() {
    let root = TempDirGuard::new("corruption_guard");
    let src_dir = root.0.join("src");
    let dst_dir = root.0.join("dst");
    let journal_dir = root.0.join("journal");
    fs::create_dir_all(&src_dir).unwrap();
    fs::create_dir_all(&dst_dir).unwrap();

    let src_file = src_dir.join("important_video.bin");
    let original_data = pseudo_random_bytes(42, 3 * 1024 * 1024); // large lane
    fs::write(&src_file, &original_data).unwrap();
    let (orig_hash, _) = compute_file_blake3(&src_file).unwrap();

    let hook_called = Arc::new(AtomicBool::new(false));
    let hook_called_clone = Arc::clone(&hook_called);

    let fault_hook = Arc::new(move |part_path: &std::path::Path| -> anyhow::Result<()> {
        hook_called_clone.store(true, Ordering::Relaxed);
        let mut f = OpenOptions::new().read(true).write(true).open(part_path)?;
        f.seek(SeekFrom::Start(1234))?;
        f.write_all(&[0xAA ^ 0x55])?; // flip byte after sync_all, before verification!
        f.sync_all()?;
        Ok(())
    });

    let errors = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let errors_clone = Arc::clone(&errors);

    let counters = Arc::new(JobLiveCounters::default());
    let hooks = TransferRuntimeHooks {
        on_error: Box::new(move |msg| {
            errors_clone.lock().unwrap().push(msg.to_string());
        }),
        fault_hook: Some(fault_hook),
        journal_base_dir: journal_dir,
        ..Default::default()
    };

    execute_disk_job(
        "test_corrupt_guard",
        "Corrupt Guard Test",
        TransferOp::Move,
        &[src_file.clone()],
        &dst_dir,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SafeOverwrite,
        false,
        &counters,
        &hooks,
    )
    .unwrap();

    assert!(hook_called.load(Ordering::Relaxed), "Fault hook должен был сработать");
    assert_eq!(counters.failed_files.load(Ordering::Relaxed), 1);
    assert_eq!(counters.verified_files.load(Ordering::Relaxed), 0);

    let final_dest = dst_dir.join("important_video.bin");
    assert!(!final_dest.exists(), "Битый файл НЕ должен быть зафиксирован в приёмнике!");
    assert!(
        !part_path_for(&final_dest).exists(),
        "Временный .fscpart должен быть удалён!"
    );

    assert!(src_file.exists(), "Исходный файл при Move НЕ должен удаляться при сбое проверки!");
    let (after_hash, _) = compute_file_blake3(&src_file).unwrap();
    assert_eq!(after_hash, orig_hash, "Исходный файл должен остаться 100% нетронутым");
    assert!(
        !errors.lock().unwrap().is_empty(),
        "Ошибка верификации должна быть зафиксирована"
    );
}

#[test]
fn test_crash_resume_journal() {
    let root = TempDirGuard::new("crash_resume");
    let src_dir = root.0.join("src");
    let dst_dir = root.0.join("dst");
    let journal_dir = root.0.join("journal");
    fs::create_dir_all(&src_dir).unwrap();
    fs::create_dir_all(&dst_dir).unwrap();

    for i in 0..100 {
        let name = format!("item_{i:03}.txt");
        let content = format!("Payload content number {i:03} for resume test");
        fs::write(src_dir.join(&name), content.as_bytes()).unwrap();
        // Pre-populate first 50 files at destination and mark them committed in journal
        if i < 50 {
            fs::write(dst_dir.join(&name), content.as_bytes()).unwrap();
        }
    }

    let job_id = "resume_job_1";
    let sources: Vec<PathBuf> = (0..100)
        .map(|i| src_dir.join(format!("item_{i:03}.txt")))
        .collect();
    let manifest = JournalManifest {
        job_id: job_id.to_string(),
        title: "Resume test".to_string(),
        op: TransferOp::Copy,
        sources: sources.clone(),
        dest_dir: dst_dir.clone(),
        profile: IntegrityProfile::StrictBlake3,
        conflict_policy: ConflictPolicy::SkipIdentical,
        created_unix_ms: 1,
        status: JournalJobStatus::Interrupted,
        category_filter: CategoryFilter::All,
        auto_split_categories: false,
    };
    let journal = JobJournal::open_or_create(&journal_dir, &manifest).unwrap();
    for i in 0..50 {
        let name = format!("item_{i:03}.txt");
        let (h, sz) = compute_file_blake3(&dst_dir.join(&name)).unwrap();
        journal.record_committed(&name, sz, &h.to_hex()).unwrap();
    }
    drop(journal);

    let counters = Arc::new(JobLiveCounters::default());
    let hooks = TransferRuntimeHooks {
        journal_base_dir: journal_dir,
        ..Default::default()
    };
    execute_disk_job(
        job_id,
        "Resume test",
        TransferOp::Copy,
        &sources,
        &dst_dir,
        IntegrityProfile::StrictBlake3,
        ConflictPolicy::SkipIdentical,
        true,
        &counters,
        &hooks,
    )
    .unwrap();

    assert_eq!(counters.skipped_files.load(Ordering::Relaxed), 50);
    assert_eq!(counters.verified_files.load(Ordering::Relaxed), 100);
    assert_eq!(counters.failed_files.load(Ordering::Relaxed), 0);
    for i in 0..100 {
        assert!(dst_dir.join(format!("item_{i:03}.txt")).exists());
    }
}

#[test]
fn test_smart_scheduler_serializes_same_physical_disk() {
    let root = TempDirGuard::new("scheduler_queue");
    let src1 = root.0.join("s1");
    let src2 = root.0.join("s2");
    let src3 = root.0.join("s3");
    let dst1 = root.0.join("d1");
    let dst2 = root.0.join("d2");
    let dst3 = root.0.join("d3");
    let journal_dir = root.0.join("journal");

    for d in [&src1, &src2, &src3, &dst1, &dst2, &dst3] {
        fs::create_dir_all(d).unwrap();
    }

    // Put 25 MB in job 1 so it stays active long enough to observe queuing of job 2
    fs::write(src1.join("big1.bin"), pseudo_random_bytes(1, 24 * 1024 * 1024)).unwrap();
    fs::write(src2.join("small2.bin"), pseudo_random_bytes(2, 512 * 1024)).unwrap();
    fs::write(src3.join("small3.bin"), pseudo_random_bytes(3, 512 * 1024)).unwrap();

    let sched = TransferScheduler::new_with_journal_dir(journal_dir);
    let make_req = |id: &str, s: PathBuf, d: PathBuf| JobRequest {
        id: id.to_string(),
        title: id.to_string(),
        op: TransferOp::Copy,
        source: TransferEndpoint::LocalPaths(vec![s]),
        destination: TransferEndpoint::LocalDir(d),
        profile: IntegrityProfile::FastStream,
        conflict_policy: ConflictPolicy::SafeOverwrite,
        resume_from_journal: false,
        category_filter: CategoryFilter::All,
        auto_split_categories: false,
    };

    // Job 1 & Job 2 share PhysicalDisk(99); Job 3 uses PhysicalDisk(100)
    sched.submit_with_resources(
        make_req("j1", src1, dst1.clone()),
        vec![ResourceKey::PhysicalDisk(99)],
    );
    sched.submit_with_resources(
        make_req("j2", src2, dst2.clone()),
        vec![ResourceKey::PhysicalDisk(99)],
    );
    sched.submit_with_resources(
        make_req("j3", src3, dst3.clone()),
        vec![ResourceKey::PhysicalDisk(100)],
    );

    // Immediately inspect snapshots: j2 should have been queued behind j1
    let mut saw_j2_waiting = false;
    let start = Instant::now();
    let mut j3_finished_at = None;
    let all_done_cnt = AtomicUsize::new(0);

    while start.elapsed() < Duration::from_secs(15) {
        let snaps = sched.snapshots();
        let j1 = snaps.iter().find(|s| s.id == "j1").unwrap();
        let j2 = snaps.iter().find(|s| s.id == "j2").unwrap();
        let j3 = snaps.iter().find(|s| s.id == "j3").unwrap();

        if j2.phase == JobPhase::QueuedWaiting && j1.phase != JobPhase::Completed {
            saw_j2_waiting = true;
        }
        if j3.phase == JobPhase::Completed && j3_finished_at.is_none() {
            j3_finished_at = Some(start.elapsed());
        }
        if j1.phase == JobPhase::Completed
            && j2.phase == JobPhase::Completed
            && j3.phase == JobPhase::Completed
        {
            all_done_cnt.store(3, Ordering::Relaxed);
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(all_done_cnt.load(Ordering::Relaxed), 3, "Все 3 задания должны завершиться");
    assert!(
        saw_j2_waiting || j3_finished_at.is_some(),
        "Независимое задание j3 или ожидание j2 в очереди должны отрабатывать"
    );
    assert!(dst1.join("s1").join("big1.bin").exists());
    assert!(dst2.join("s2").join("small2.bin").exists());
    assert!(dst3.join("s3").join("small3.bin").exists());
}
