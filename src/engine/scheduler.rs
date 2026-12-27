use crate::engine::classifier::CategoryFilter;
use crate::engine::disk_transfer::{execute_disk_job_filtered, TransferRuntimeHooks};
use crate::engine::journal::app_data_root;
use crate::hardware::disk_probe::resource_key_for_path;
use crate::phone::adb_backend;
use crate::phone::mtp_wpd;
use crate::types::{
    IntegrityProfile, JobLiveCounters, JobPhase, JobRequest, JobSnapshot, ResourceKey,
    SharedCounters, TransferEndpoint, TransferOp,
};
use crate::wifi::protocol as wifi_protocol;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

struct ManagedJob {
    request: JobRequest,
    resources: Vec<ResourceKey>,
    counters: SharedCounters,
    phase: JobPhase,
    wait_reason: Option<String>,
    current_file: String,
    errors: Vec<String>,
    started_at: Option<Instant>,
    finished_elapsed: Option<f64>,
    last_sample_at: Instant,
    last_sample_bytes: u64,
    speed_bps: f64,
    peak_speed_bps: f64,
}

struct SchedulerState {
    jobs: Vec<Arc<Mutex<ManagedJob>>>,
    queue: VecDeque<String>,
    active_resources: HashMap<ResourceKey, String>,
    journal_base_dir: PathBuf,
}

#[derive(Clone)]
pub struct TransferScheduler {
    state: Arc<Mutex<SchedulerState>>,
}

impl Default for TransferScheduler {
    fn default() -> Self {
        Self::new_with_journal_dir(app_data_root())
    }
}

impl TransferScheduler {
    pub fn new_with_journal_dir(journal_base_dir: PathBuf) -> Self {
        Self {
            state: Arc::new(Mutex::new(SchedulerState {
                jobs: Vec::new(),
                queue: VecDeque::new(),
                active_resources: HashMap::new(),
                journal_base_dir,
            })),
        }
    }

    pub fn submit(&self, request: JobRequest) -> String {
        let resources = compute_job_resources(&request);
        let id = request.id.clone();
        let managed = Arc::new(Mutex::new(ManagedJob {
            request,
            resources,
            counters: Arc::new(JobLiveCounters::default()),
            phase: JobPhase::QueuedWaiting,
            wait_reason: Some("Проверка очереди дисков...".to_string()),
            current_file: String::new(),
            errors: Vec::new(),
            started_at: None,
            finished_elapsed: None,
            last_sample_at: Instant::now(),
            last_sample_bytes: 0,
            speed_bps: 0.0,
            peak_speed_bps: 0.0,
        }));

        {
            let mut st = self.state.lock().unwrap();
            st.jobs.push(managed);
            st.queue.push_back(id.clone());
        }
        self.pump_queue();
        id
    }

    /// Submit a job with explicit ResourceKeys (useful for deterministic scheduling tests).
    pub fn submit_with_resources(&self, request: JobRequest, resources: Vec<ResourceKey>) -> String {
        let id = request.id.clone();
        let managed = Arc::new(Mutex::new(ManagedJob {
            request,
            resources,
            counters: Arc::new(JobLiveCounters::default()),
            phase: JobPhase::QueuedWaiting,
            wait_reason: Some("Проверка очереди дисков...".to_string()),
            current_file: String::new(),
            errors: Vec::new(),
            started_at: None,
            finished_elapsed: None,
            last_sample_at: Instant::now(),
            last_sample_bytes: 0,
            speed_bps: 0.0,
            peak_speed_bps: 0.0,
        }));
        {
            let mut st = self.state.lock().unwrap();
            st.jobs.push(managed);
            st.queue.push_back(id.clone());
        }
        self.pump_queue();
        id
    }

    pub fn pump_queue(&self) {
        let mut to_launch: Vec<Arc<Mutex<ManagedJob>>> = Vec::new();
        {
            let mut st = self.state.lock().unwrap();
            let mut remaining = VecDeque::new();

            while let Some(job_id) = st.queue.pop_front() {
                let Some(job_arc) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == job_id).cloned() else {
                    continue;
                };
                let (cancelled, force_start, resources) = {
                    let g = job_arc.lock().unwrap();
                    (
                        g.counters.cancelled.load(Ordering::Relaxed),
                        g.counters.force_start.load(Ordering::Relaxed),
                        g.resources.clone(),
                    )
                };
                if cancelled {
                    let mut g = job_arc.lock().unwrap();
                    g.phase = JobPhase::Cancelled;
                    g.wait_reason = None;
                    continue;
                }

                let busy_res = if force_start {
                    None
                } else {
                    resources
                        .iter()
                        .find(|r| st.active_resources.contains_key(*r))
                        .cloned()
                };

                if let Some(conflict) = busy_res {
                    let mut g = job_arc.lock().unwrap();
                    g.phase = JobPhase::QueuedWaiting;
                    g.wait_reason = Some(format!("Ожидание ресурса: {}", conflict.label_ru()));
                    remaining.push_back(job_id);
                } else {
                    for r in &resources {
                        st.active_resources.insert(r.clone(), job_id.clone());
                    }
                    {
                        let mut g = job_arc.lock().unwrap();
                        g.phase = JobPhase::Preparing;
                        g.wait_reason = None;
                        g.started_at = Some(Instant::now());
                        g.last_sample_at = Instant::now();
                    }
                    to_launch.push(job_arc);
                }
            }
            st.queue = remaining;
        }

        for job_arc in to_launch {
            let sched = self.clone();
            std::thread::spawn(move || {
                sched.run_managed_job(job_arc);
            });
        }
    }

    fn run_managed_job(&self, job_arc: Arc<Mutex<ManagedJob>>) {
        let (req, counters, resources, journal_base_dir) = {
            let st = self.state.lock().unwrap();
            let g = job_arc.lock().unwrap();
            (
                g.request.clone(),
                Arc::clone(&g.counters),
                g.resources.clone(),
                st.journal_base_dir.clone(),
            )
        };

        let job_arc_phase = Arc::clone(&job_arc);
        let job_arc_file = Arc::clone(&job_arc);
        let job_arc_err = Arc::clone(&job_arc);

        let hooks = TransferRuntimeHooks {
            on_phase: Box::new(move |p| {
                let mut g = job_arc_phase.lock().unwrap();
                g.phase = p;
            }),
            on_current_file: Box::new(move |f| {
                let mut g = job_arc_file.lock().unwrap();
                g.current_file = f.to_string();
            }),
            on_error: Box::new(move |err| {
                let mut g = job_arc_err.lock().unwrap();
                if g.errors.len() < 200 {
                    g.errors.push(err.to_string());
                }
            }),
            fault_hook: None,
            read_fault_hook: None,
            journal_base_dir,
        };

        let result = match (&req.source, &req.destination) {
            (TransferEndpoint::LocalPaths(srcs), TransferEndpoint::LocalDir(dest)) => {
                execute_disk_job_filtered(
                    &req.id,
                    &req.title,
                    req.op,
                    srcs,
                    dest,
                    req.profile,
                    req.conflict_policy,
                    req.resume_from_journal,
                    req.category_filter,
                    req.auto_split_categories,
                    &counters,
                    &hooks,
                )
            }
            (
                TransferEndpoint::Adb {
                    serial,
                    paths,
                    ..
                },
                TransferEndpoint::LocalDir(dest),
            ) => adb_backend::transfer_adb_to_pc_filtered(
                serial,
                paths,
                dest,
                req.op,
                req.profile,
                req.conflict_policy,
                req.category_filter,
                req.auto_split_categories,
                &counters,
                &hooks,
            ),
            (
                TransferEndpoint::LocalPaths(srcs),
                TransferEndpoint::AdbDir { serial, dir, .. },
            ) => adb_backend::transfer_pc_to_adb(
                srcs,
                serial,
                dir,
                req.op,
                req.profile,
                &counters,
                &hooks,
            ),
            (
                TransferEndpoint::Mtp {
                    device_id,
                    items,
                    ..
                },
                TransferEndpoint::LocalDir(dest),
            ) => mtp_wpd::transfer_mtp_to_pc_filtered(
                device_id,
                items,
                dest,
                req.op,
                req.profile,
                req.conflict_policy,
                req.category_filter,
                req.auto_split_categories,
                &counters,
                &hooks,
            ),
            (
                TransferEndpoint::WifiPhone {
                    ip,
                    port,
                    paths,
                    ..
                },
                TransferEndpoint::LocalDir(dest),
            ) => wifi_protocol::transfer_wifi_phone_to_pc_filtered(
                ip,
                *port,
                paths,
                dest,
                req.op,
                req.profile,
                req.conflict_policy,
                req.category_filter,
                req.auto_split_categories,
                &counters,
                &hooks,
            ),
            (
                TransferEndpoint::LocalPaths(srcs),
                TransferEndpoint::WifiPhoneDir { ip, port, dir, .. },
            ) => wifi_protocol::transfer_pc_to_wifi_phone(
                srcs,
                ip,
                *port,
                dir,
                req.op,
                &counters,
                &hooks,
            ),
            _ => Err(anyhow::anyhow!(
                "Данная комбинация источника и приёмника пока не поддерживается"
            )),
        };

        {
            let mut g = job_arc.lock().unwrap();
            if let Some(started) = g.started_at {
                g.finished_elapsed = Some(started.elapsed().as_secs_f64());
            }
            if counters.cancelled.load(Ordering::Relaxed) {
                g.phase = JobPhase::Cancelled;
            } else if let Err(e) = result {
                g.errors.push(format!("{e:#}"));
                g.phase = JobPhase::CompletedWithErrors;
            } else if !g.errors.is_empty() || counters.failed_files.load(Ordering::Relaxed) > 0 {
                g.phase = JobPhase::CompletedWithErrors;
            } else {
                g.phase = JobPhase::Completed;
            }
        }

        // Release physical resources owned by this job and wake waiting jobs
        {
            let mut st = self.state.lock().unwrap();
            for r in resources {
                if st.active_resources.get(&r).map(|s| s == &req.id).unwrap_or(false) {
                    st.active_resources.remove(&r);
                }
            }
        }
        self.pump_queue();
    }

    pub fn pause_job(&self, job_id: &str) {
        let st = self.state.lock().unwrap();
        if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == job_id) {
            let mut g = j.lock().unwrap();
            g.counters.paused.store(true, Ordering::Relaxed);
            if matches!(g.phase, JobPhase::Transferring | JobPhase::Verifying) {
                g.phase = JobPhase::Paused;
            }
        }
    }

    pub fn resume_job(&self, job_id: &str) {
        let st = self.state.lock().unwrap();
        if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == job_id) {
            let mut g = j.lock().unwrap();
            g.counters.paused.store(false, Ordering::Relaxed);
            if g.phase == JobPhase::Paused {
                g.phase = JobPhase::Transferring;
            }
        }
    }

    pub fn cancel_job(&self, job_id: &str) {
        {
            let st = self.state.lock().unwrap();
            if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == job_id) {
                let mut g = j.lock().unwrap();
                g.counters.cancelled.store(true, Ordering::Relaxed);
                g.counters.paused.store(false, Ordering::Relaxed);
                if g.phase == JobPhase::QueuedWaiting {
                    g.phase = JobPhase::Cancelled;
                    g.wait_reason = None;
                }
            }
        }
        self.pump_queue();
    }

    pub fn force_start_job(&self, job_id: &str) {
        {
            let st = self.state.lock().unwrap();
            if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == job_id) {
                j.lock().unwrap().counters.force_start.store(true, Ordering::Relaxed);
            }
        }
        self.pump_queue();
    }

    pub fn clear_finished(&self) {
        let mut st = self.state.lock().unwrap();
        st.jobs.retain(|j| {
            let phase = j.lock().unwrap().phase;
            !matches!(
                phase,
                JobPhase::Completed | JobPhase::CompletedWithErrors | JobPhase::Cancelled
            )
        });
    }

    pub fn register_external_job(
        &self,
        id: String,
        title: String,
        op: TransferOp,
        profile: IntegrityProfile,
        counters: SharedCounters,
    ) {
        let req = JobRequest {
            id: id.clone(),
            title,
            op,
            source: TransferEndpoint::LocalPaths(Vec::new()),
            destination: TransferEndpoint::LocalDir(PathBuf::new()),
            profile,
            conflict_policy: crate::types::ConflictPolicy::SafeOverwrite,
            resume_from_journal: false,
            category_filter: CategoryFilter::All,
            auto_split_categories: false,
        };
        let managed = Arc::new(Mutex::new(ManagedJob {
            request: req,
            resources: vec![ResourceKey::PhoneWifi(id)],
            counters,
            phase: JobPhase::Transferring,
            wait_reason: None,
            current_file: String::new(),
            errors: Vec::new(),
            started_at: Some(Instant::now()),
            finished_elapsed: None,
            last_sample_at: Instant::now(),
            last_sample_bytes: 0,
            speed_bps: 0.0,
            peak_speed_bps: 0.0,
        }));
        let mut st = self.state.lock().unwrap();
        st.jobs.push(managed);
    }

    pub fn update_external_file(&self, id: &str, phase: JobPhase, current_file: &str) {
        let st = self.state.lock().unwrap();
        if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == id) {
            let mut g = j.lock().unwrap();
            g.phase = phase;
            g.current_file = current_file.to_string();
        }
    }

    pub fn push_external_error(&self, id: &str, err: &str) {
        let st = self.state.lock().unwrap();
        if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == id) {
            let mut g = j.lock().unwrap();
            if g.errors.len() < 200 {
                g.errors.push(err.to_string());
            }
        }
    }

    pub fn finish_external_job(&self, id: &str, cancelled: bool) {
        let st = self.state.lock().unwrap();
        if let Some(j) = st.jobs.iter().find(|j| j.lock().unwrap().request.id == id) {
            let mut g = j.lock().unwrap();
            if let Some(started) = g.started_at {
                g.finished_elapsed = Some(started.elapsed().as_secs_f64());
            }
            if cancelled {
                g.phase = JobPhase::Cancelled;
            } else if !g.errors.is_empty() || g.counters.failed_files.load(Ordering::Relaxed) > 0 {
                g.phase = JobPhase::CompletedWithErrors;
            } else {
                g.phase = JobPhase::Completed;
            }
        }
    }

    pub fn snapshots(&self) -> Vec<JobSnapshot> {
        let jobs: Vec<Arc<Mutex<ManagedJob>>> = {
            let st = self.state.lock().unwrap();
            st.jobs.clone()
        };

        jobs.into_iter()
            .map(|arc| {
                let mut g = arc.lock().unwrap();
                let done_bytes = g.counters.done_bytes.load(Ordering::Relaxed);
                let total_bytes = g.counters.total_bytes.load(Ordering::Relaxed);
                let elapsed = g
                    .finished_elapsed
                    .unwrap_or_else(|| g.started_at.map(|s| s.elapsed().as_secs_f64()).unwrap_or(0.0));

                let is_active = matches!(
                    g.phase,
                    JobPhase::Preparing | JobPhase::Transferring | JobPhase::Verifying
                );

                if is_active {
                    let dt = g.last_sample_at.elapsed().as_secs_f64();
                    if dt >= 0.25 {
                        let delta = done_bytes.saturating_sub(g.last_sample_bytes) as f64;
                        let inst = delta / dt;
                        g.speed_bps = if g.speed_bps == 0.0 {
                            inst
                        } else {
                            g.speed_bps * 0.55 + inst * 0.45
                        };
                        if g.speed_bps > g.peak_speed_bps {
                            g.peak_speed_bps = g.speed_bps;
                        }
                        g.last_sample_bytes = done_bytes;
                        g.last_sample_at = Instant::now();
                    }
                } else if g.phase != JobPhase::Paused {
                    g.speed_bps = 0.0;
                }

                let avg_speed_bps = if elapsed > 0.1 {
                    done_bytes as f64 / elapsed
                } else {
                    0.0
                };
                let eta_seconds = if is_active && g.speed_bps > 1024.0 && total_bytes > done_bytes {
                    Some(((total_bytes - done_bytes) as f64 / g.speed_bps) as u64)
                } else {
                    None
                };

                JobSnapshot {
                    id: g.request.id.clone(),
                    title: g.request.title.clone(),
                    op: g.request.op,
                    profile: g.request.profile,
                    phase: g.phase,
                    wait_reason: g.wait_reason.clone(),
                    current_file: g.current_file.clone(),
                    total_files: g.counters.total_files.load(Ordering::Relaxed),
                    done_files: g.counters.done_files.load(Ordering::Relaxed),
                    skipped_files: g.counters.skipped_files.load(Ordering::Relaxed),
                    failed_files: g.counters.failed_files.load(Ordering::Relaxed),
                    verified_files: g.counters.verified_files.load(Ordering::Relaxed),
                    salvaged_files: g.counters.salvaged_files.load(Ordering::Relaxed),
                    damaged_bytes: g.counters.damaged_bytes.load(Ordering::Relaxed),
                    total_bytes,
                    done_bytes,
                    speed_bps: g.speed_bps,
                    avg_speed_bps,
                    peak_speed_bps: g.peak_speed_bps,
                    eta_seconds,
                    errors: g.errors.clone(),
                    elapsed_secs: elapsed,
                    resources: g.resources.clone(),
                }
            })
            .collect()
    }
}

pub fn compute_job_resources(req: &JobRequest) -> Vec<ResourceKey> {
    let mut keys = HashSet::new();
    match &req.source {
        TransferEndpoint::LocalPaths(paths) => {
            for p in paths {
                if let Some(k) = resource_key_for_path(p) {
                    keys.insert(k);
                }
            }
        }
        TransferEndpoint::LocalDir(p) => {
            if let Some(k) = resource_key_for_path(p) {
                keys.insert(k);
            }
        }
        TransferEndpoint::Adb { serial, .. } | TransferEndpoint::AdbDir { serial, .. } => {
            keys.insert(ResourceKey::PhoneUsb(serial.clone()));
        }
        TransferEndpoint::Mtp { device_id, .. } => {
            keys.insert(ResourceKey::PhoneUsb(device_id.clone()));
        }
        TransferEndpoint::WifiPhone { device_id, .. }
        | TransferEndpoint::WifiPhoneDir { device_id, .. } => {
            keys.insert(ResourceKey::PhoneWifi(device_id.clone()));
        }
    }

    match &req.destination {
        TransferEndpoint::LocalPaths(paths) => {
            for p in paths {
                if let Some(k) = resource_key_for_path(p) {
                    keys.insert(k);
                }
            }
        }
        TransferEndpoint::LocalDir(p) => {
            if let Some(k) = resource_key_for_path(p) {
                keys.insert(k);
            }
        }
        TransferEndpoint::Adb { serial, .. } | TransferEndpoint::AdbDir { serial, .. } => {
            keys.insert(ResourceKey::PhoneUsb(serial.clone()));
        }
        TransferEndpoint::Mtp { device_id, .. } => {
            keys.insert(ResourceKey::PhoneUsb(device_id.clone()));
        }
        TransferEndpoint::WifiPhone { device_id, .. }
        | TransferEndpoint::WifiPhoneDir { device_id, .. } => {
            keys.insert(ResourceKey::PhoneWifi(device_id.clone()));
        }
    }

    keys.into_iter().collect()
}
