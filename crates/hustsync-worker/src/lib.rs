#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use chrono::Utc;
use hustsync_config_parser::WorkerConfig;
use hustsync_internal::msg::{WorkerStatus, ZERO_TIME};
use hustsync_internal::status::SyncStatus;
use reqwest::Client;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

pub mod cgroup;
pub mod error;
pub mod hooks;
pub mod job;
pub mod metrics;
pub mod provider;
pub mod reach;
pub mod schedule;
pub mod server;

pub use error::{HookError, HookErrorKind, WorkerError};

pub use job::{CtrlAction, MirrorJob};
use provider::MirrorProvider;
use schedule::ScheduleQueue;

const DEFAULT_MANAGER_API_BASE: &str = "http://localhost:14242";

pub struct JobMessage {
    pub status: SyncStatus,
    pub name: String,
    pub msg: String,
    pub schedule: bool,
    pub upstream: String,
    pub size: Option<String>,
    pub is_master: bool,
    pub retrying: bool,
}

use tokio::task::JoinSet;

/// Resolve the effective list of manager API base URLs from worker manager
/// config.
///
/// If `api_base_list` is set and non-empty it is returned directly — this is
/// the HA broadcast list. Otherwise the comma-separated `api_base` string is
/// split and trimmed as a fallback, matching Go's `worker/worker.go` `apiBases`
/// helper.
fn resolve_api_bases(cfg: &hustsync_config_parser::WorkerManagerConfig) -> Vec<String> {
    if let Some(list) = &cfg.api_base_list
        && !list.is_empty()
    {
        return list.clone();
    }
    cfg.api_base
        .as_deref()
        .unwrap_or(DEFAULT_MANAGER_API_BASE)
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect()
}

/// Attempt to POST `msg` to `url` up to 10 times (1 s between attempts).
/// Fails with the last attempt's error or `"cancelled"` on shutdown.
async fn try_register(
    client: &Client,
    url: &str,
    msg: &WorkerStatus,
    exit_token: &CancellationToken,
) -> Result<(), String> {
    let mut last = String::new();
    for left in (0..10).rev() {
        if exit_token.is_cancelled() {
            return Err("cancelled".into());
        }
        let send_res = tokio::select! {
            biased;
            () = exit_token.cancelled() => return Err("cancelled".into()),
            res = client.post(url).json(msg).send() => res,
        };
        match send_res {
            Ok(resp) if resp.status().is_success() => {
                tracing::info!("Successfully registered to manager: {}", url);
                return Ok(());
            }
            Ok(resp) => last = format!("HTTP {}", resp.status()),
            Err(e) => last = e.to_string(),
        }
        if left > 0 {
            tokio::select! {
                biased;
                () = exit_token.cancelled() => return Err("cancelled".into()),
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    }
    Err(last)
}

fn format_manager_url(base: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

async fn push_initial_schedules(
    client: &reqwest::Client,
    api_bases: &[String],
    worker_name: &str,
    sched_msg: &hustsync_internal::msg::MirrorSchedules,
) {
    for root in api_bases {
        let url = format_manager_url(root, &format!("workers/{worker_name}/schedules"));
        match client.post(&url).json(sched_msg).send().await {
            Ok(resp) if resp.status().is_success() => {}
            Ok(resp) => {
                tracing::warn!("Initial schedule push to {url} returned {}", resp.status());
            }
            Err(e) => {
                tracing::warn!("Initial schedule push to {url} failed: {e}");
            }
        }
    }
}

/// Records the names of mirrors that differ between the current mirror
/// config snapshot and a freshly-loaded config slice. Names that appear
/// only in the old snapshot are `removed`; names only in the new config are
/// `added`; names in both are `modified` only when their full config differs,
/// matching Go's `reflect.DeepEqual`-based hot-reload diff.
struct MirrorDiff {
    added: Vec<String>,
    removed: Vec<String>,
    modified: Vec<String>,
}

fn choose_exec_list(mirror_list: Option<&[String]>, global_list: Option<&[String]>) -> Vec<String> {
    if let Some(list) = mirror_list
        && !list.is_empty()
    {
        return list.to_vec();
    }
    global_list.map(<[String]>::to_vec).unwrap_or_default()
}

fn resolve_exec_commands(
    m_cfg: &hustsync_config_parser::MirrorConfig,
    g_cfg: &WorkerConfig,
) -> (Vec<String>, Vec<String>) {
    let mirror_status = m_cfg.exec_on_status.as_ref();
    let global_status = g_cfg
        .global
        .as_ref()
        .and_then(|g| g.exec_on_status.as_ref());

    let mut on_success = choose_exec_list(
        mirror_status.and_then(|s| s.exec_on_success.as_deref()),
        global_status.and_then(|s| s.exec_on_success.as_deref()),
    );
    let mut on_failure = choose_exec_list(
        mirror_status.and_then(|s| s.exec_on_failure.as_deref()),
        global_status.and_then(|s| s.exec_on_failure.as_deref()),
    );

    if let Some(extra) = &m_cfg.exec_on_status_extra {
        if let Some(list) = &extra.exec_on_success_extra {
            on_success.extend(list.iter().cloned());
        }
        if let Some(list) = &extra.exec_on_failure_extra {
            on_failure.extend(list.iter().cloned());
        }
    }

    (on_success, on_failure)
}

/// Compare the current mirror config snapshot against a new config slice.
fn diff_mirror_configs(
    old: &HashMap<String, hustsync_config_parser::MirrorConfig>,
    new_cfg: &[hustsync_config_parser::MirrorConfig],
) -> MirrorDiff {
    let new_by_name: HashMap<&str, &hustsync_config_parser::MirrorConfig> = new_cfg
        .iter()
        .filter_map(|m| m.name.as_deref().map(|name| (name, m)))
        .collect();

    let mut removed = Vec::new();
    let mut modified = Vec::new();

    for (name, old_cfg) in old {
        match new_by_name.get(name.as_str()) {
            Some(new_cfg) if *new_cfg != old_cfg => modified.push(name.clone()),
            Some(_) => {}
            None => removed.push(name.clone()),
        }
    }

    let old_names: std::collections::HashSet<&str> = old.keys().map(|s| s.as_str()).collect();

    let added: Vec<String> = new_cfg
        .iter()
        .filter_map(|m| m.name.as_deref())
        .filter(|n| !old_names.contains(*n))
        .map(|n| n.to_owned())
        .collect();

    MirrorDiff {
        added,
        removed,
        modified,
    }
}

pub struct Worker {
    pub cfg: Arc<WorkerConfig>,
    pub jobs: Arc<RwLock<HashMap<String, MirrorJob>>>,
    mirror_configs: Arc<RwLock<HashMap<String, hustsync_config_parser::MirrorConfig>>>,
    pub job_handles: Mutex<JoinSet<()>>,

    pub manager_tx: mpsc::Sender<JobMessage>,
    pub manager_rx: Mutex<Option<mpsc::Receiver<JobMessage>>>,
    pub semaphore: Arc<Semaphore>,
    cgroups: Option<Arc<cgroup::Cgroups>>,
    pub running: Arc<std::sync::atomic::AtomicUsize>,
    concurrent: usize,
    metrics: Arc<metrics::Metrics>,
    pub reach: Arc<reach::Reach>,
    pub schedule_queue: Arc<Mutex<ScheduleQueue>>,
    pub exit_token: CancellationToken,
    /// Tells the status relay to send what is queued and stop.
    drain: CancellationToken,
    relay: Mutex<Option<tokio::task::JoinHandle<()>>>,

    pub http_client: Option<Client>,
}

async fn requeue_if_needed(
    msg: &JobMessage,
    jobs_handle: &RwLock<HashMap<String, MirrorJob>>,
    schedule_queue: &Mutex<ScheduleQueue>,
) {
    if !msg.schedule {
        return;
    }
    let jobs = jobs_handle.read().await;
    if let Some(job) = jobs.get(&msg.name)
        && !matches!(
            job.state(),
            job::STATE_PAUSED | job::STATE_DISABLED | job::STATE_HALTING
        )
        && let Some(next) = job.next_run(Utc::now())
    {
        schedule_queue.lock().await.add_job(next, job.clone());
    }
}

fn initial_schedule_time(
    job: &MirrorJob,
    now: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    if job.is_daemon || job.cron.is_none() {
        Some(now)
    } else {
        job.next_run(now)
    }
}

fn worker_name(cfg: &WorkerConfig) -> &str {
    cfg.global
        .as_ref()
        .and_then(|g| g.name.as_deref())
        .filter(|s| !s.is_empty())
        .unwrap_or("default_worker")
}

impl Worker {
    /// Builds the worker; fails when `[cgroup]` is enabled but unusable.
    pub fn new(mut cfg: WorkerConfig) -> std::io::Result<Self> {
        // Ignore SIGPIPE process-wide: a broken pipe from an rsync (or other)
        // child must not terminate the worker. Providers already observe
        // child exit status and surface errors through ProviderError.
        #[cfg(unix)]
        // SAFETY: SIG_IGN is async-signal-safe; Worker::new runs before any
        // other thread exists, so installing a process-wide disposition here
        // is race-free.
        unsafe {
            use nix::sys::signal::{SigHandler, Signal, signal as nix_signal};
            let _ = nix_signal(Signal::SIGPIPE, SigHandler::SigIgn);
        }

        if let Some(ref mut global) = cfg.global
            && let Some(ref mut retry) = global.retry
            && retry.retry.unwrap_or(0) == 0
        {
            retry.retry = Some(2); // defaultMaxRetry
        }

        let cfg = Arc::new(cfg);

        let worker_name = worker_name(&cfg);
        let cgroups = cfg
            .cgroup
            .as_ref()
            .filter(|c| c.enable == Some(true))
            .map(|c| cgroup::Cgroups::init_for_worker(c, worker_name))
            .transpose()?
            .map(Arc::new);

        let concurrent = cfg.global.as_ref().and_then(|g| g.concurrent).unwrap_or(10) as usize;
        let reach = Arc::new(reach::Reach::default());
        let metrics = metrics::Metrics::new(cfg.metrics.as_ref(), Arc::clone(&reach))
            .unwrap_or_else(|e| {
                tracing::error!("Invalid [metrics] config: {}; falling back to defaults", e);
                metrics::Metrics::default()
            });

        let (manager_tx, manager_rx) = mpsc::channel(32);

        let semaphore = Arc::new(Semaphore::new(concurrent));
        let exit_token = CancellationToken::new();

        let mut jobs_map = HashMap::new();
        let mut mirror_configs = HashMap::new();
        let mut handles = JoinSet::new();
        let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        if let Some(mirrors) = &cfg.mirrors {
            for m_cfg in mirrors {
                if let Some(name) = &m_cfg.name {
                    let provider = match Self::create_provider(name, m_cfg, &cfg, cgroups.as_ref())
                    {
                        Ok(p) => p,
                        Err(e) => {
                            tracing::error!("Failed to create provider for {}: {}", name, e);
                            continue;
                        }
                    };

                    let hooks = Self::build_hooks(m_cfg, &cfg);
                    let (mut job, actor) = job::JobActor::new(
                        name.clone(),
                        manager_tx.clone(),
                        Arc::clone(&semaphore),
                        provider,
                        hooks,
                    );
                    job.cron = m_cfg.cron.clone();
                    let actor = actor.with_running(Arc::clone(&running));
                    jobs_map.insert(name.clone(), job);
                    mirror_configs.insert(name.clone(), m_cfg.clone());
                    handles.spawn(actor.run());
                }
            }
        }

        let mut worker = Worker {
            cfg: Arc::clone(&cfg),
            jobs: Arc::new(RwLock::new(jobs_map)),
            mirror_configs: Arc::new(RwLock::new(mirror_configs)),
            job_handles: Mutex::new(handles),
            manager_tx,
            manager_rx: Mutex::new(Some(manager_rx)),
            semaphore,
            cgroups,
            running,
            concurrent,
            metrics: Arc::new(metrics),
            reach,
            schedule_queue: Arc::new(Mutex::new(ScheduleQueue::new())),
            exit_token,
            drain: CancellationToken::new(),
            relay: Mutex::new(None),
            http_client: None,
        };

        let ca = cfg
            .manager
            .as_ref()
            .and_then(|m| m.ca_cert.as_ref())
            .filter(|s| !s.is_empty());
        match hustsync_internal::util::create_http_client(ca) {
            Ok(client) => worker.http_client = Some(client),
            Err(e) => tracing::error!("Error initializing HTTP client: {}", e),
        }

        Ok(worker)
    }

    async fn fetch_job_status(&self) -> Vec<hustsync_internal::msg::MirrorStatus> {
        let Some(manager_cfg) = &self.cfg.manager else {
            return vec![];
        };
        // Reads always use the first (primary) manager only.
        let api_bases = resolve_api_bases(manager_cfg);
        let root = api_bases
            .first()
            .map(|s| s.as_str())
            .unwrap_or(DEFAULT_MANAGER_API_BASE);
        let url = format_manager_url(root, &format!("workers/{}/jobs", self.name()));

        match hustsync_internal::util::get_json::<Vec<hustsync_internal::msg::MirrorStatus>>(
            &url,
            self.http_client.as_ref(),
        )
        .await
        {
            Ok(statuses) => {
                self.reach.ok(root);
                statuses
            }
            Err(e) => {
                self.reach.fail(root, &e);
                tracing::error!("Failed to fetch job status from manager: {}", e);
                vec![]
            }
        }
    }

    fn create_provider(
        name: &str,
        m_cfg: &hustsync_config_parser::MirrorConfig,
        g_cfg: &WorkerConfig,
        cg: Option<&Arc<cgroup::Cgroups>>,
    ) -> Result<Box<dyn MirrorProvider>, provider::ProviderError> {
        provider::build_provider(name, m_cfg, g_cfg, cg)
    }

    /// Assemble the hook chain for one mirror. Order matters — `pre_*`
    /// runs in this vec order, `post_*` in reverse (LIFO).
    fn build_hooks(
        m_cfg: &hustsync_config_parser::MirrorConfig,
        g_cfg: &WorkerConfig,
    ) -> Vec<Arc<dyn hooks::JobHook>> {
        let mut chain: Vec<Arc<dyn hooks::JobHook>> = Vec::new();
        // Before working_dir, which would turn a missing dataset or subvolume into a plain directory.
        #[cfg(target_os = "linux")]
        {
            if let Some(pool) = g_cfg.zpool() {
                chain.push(Arc::new(hooks::ZfsHook::new(pool)));
            }
            if let Some(snap) = g_cfg.snapshot_path(m_cfg) {
                chain.push(Arc::new(hooks::BtrfsSnapshotHook::new(snap)));
            }
        }
        // 1. Built-in: ensure working_dir exists before anything else.
        chain.push(Arc::new(hooks::WorkingDirHook::new()));
        // 2. Built-in: rotate and stamp the log file before the provider
        //    runs, so the new path is what the exec hook env and the
        //    provider itself see.
        let keep = m_cfg
            .log_retention
            .or_else(|| g_cfg.global.as_ref()?.log_retention)
            .unwrap_or(hooks::loglimit::RETENTION);
        let gzip = m_cfg
            .log_gzip
            .or_else(|| g_cfg.global.as_ref()?.log_gzip)
            .unwrap_or_default();
        chain.push(Arc::new(hooks::LogLimitHook::retaining(keep).gzip(gzip)));
        // 3. User-configured exec_on_{success,failure}. `exec_on_status_extra`
        //    (mirror-level additions to global defaults) is appended after
        //    the base list, matching Go's "append extra to the end".
        let (on_success, on_failure) = resolve_exec_commands(m_cfg, g_cfg);
        if !on_success.is_empty() || !on_failure.is_empty() {
            chain.push(Arc::new(hooks::ExecPostHook::new(on_success, on_failure)));
        }
        chain
    }

    pub fn name(&self) -> String {
        worker_name(&self.cfg).to_owned()
    }

    pub fn url(&self) -> String {
        let proto = if let Some(server) = &self.cfg.server {
            if server.ssl_cert.as_deref().unwrap_or("").is_empty()
                && server.ssl_key.as_deref().unwrap_or("").is_empty()
            {
                "http"
            } else {
                "https"
            }
        } else {
            "http"
        };

        let hostname = self
            .cfg
            .server
            .as_ref()
            .and_then(|s| s.hostname.clone())
            .unwrap_or_else(|| "localhost".to_string());

        let port = self
            .cfg
            .server
            .as_ref()
            .and_then(|s| s.listen_port)
            .unwrap_or(6000);

        format!("{}://{}:{}/", proto, hostname, port)
    }

    pub async fn register_worker(&self) {
        let Some(manager_cfg) = &self.cfg.manager else {
            tracing::warn!("No manager configuration found, skipping registration.");
            return;
        };

        let Some(client) = &self.http_client else {
            return;
        };

        let msg = WorkerStatus {
            id: self.name(),
            url: self.url(),
            token: manager_cfg.token.clone().unwrap_or_default(),
            last_online: Utc::now(),
            last_register: Utc::now(),
        };

        for root in resolve_api_bases(manager_cfg) {
            if self.exit_token.is_cancelled() {
                return;
            }
            let url = format_manager_url(&root, "workers");
            match try_register(client, &url, &msg, &self.exit_token).await {
                Ok(()) => {
                    self.reach.ok(&root);
                }
                Err(e) => {
                    if !self.exit_token.is_cancelled() {
                        self.reach.fail(&root, &e);
                    }
                    tracing::warn!("Failed to register to manager after retries: {}", url);
                }
            }
        }
    }

    /// Bootstrap the schedule queue: apply statuses fetched from manager, schedule
    /// unknown jobs immediately, and push the initial schedule snapshot back.
    async fn bootstrap_queue(&self, initial_statuses: Vec<hustsync_internal::msg::MirrorStatus>) {
        let mut queue = self.schedule_queue.lock().await;
        let jobs = self.jobs.read().await;
        let mut unset = jobs
            .keys()
            .map(|k| (k.clone(), true))
            .collect::<HashMap<String, bool>>();

        for s in initial_statuses {
            if let Some(job) = jobs.get(&s.name) {
                unset.remove(&s.name);
                match s.status {
                    SyncStatus::Disabled => {
                        job.set_state(crate::job::STATE_DISABLED);
                    }
                    SyncStatus::Paused => {
                        job.set_state(crate::job::STATE_PAUSED);
                    }
                    _ => {
                        job.set_state(crate::job::STATE_NONE);
                        let next = if job.is_daemon {
                            Some(Utc::now())
                        } else {
                            let base = if job.cron.is_some() {
                                s.last_update.max(Utc::now())
                            } else {
                                s.last_update
                            };
                            job.next_run(base)
                        };
                        if let Some(next) = next {
                            queue.add_job(next, job.clone());
                        }
                    }
                }
            }
        }
        for (name, _) in unset {
            if let Some(job) = jobs.get(&name)
                && let Some(next) = initial_schedule_time(job, Utc::now())
            {
                queue.add_job(next, job.clone());
            }
        }

        // Push initial schedule snapshot; drop locks before the network I/O.
        if let Some(client) = &self.http_client
            && let Some(manager_cfg) = &self.cfg.manager
        {
            let s: Vec<_> = queue
                .get_jobs()
                .into_iter()
                .map(|info| hustsync_internal::msg::MirrorSchedule {
                    name: info.job_name,
                    next_schedule: info.next_scheduled,
                })
                .collect();
            drop(queue);
            drop(jobs);

            let sched_msg = hustsync_internal::msg::MirrorSchedules { schedules: s };
            let api_bases = resolve_api_bases(manager_cfg);
            let worker_name = self.name();
            push_initial_schedules(client, &api_bases, &worker_name, &sched_msg).await;
        }
    }

    /// Spawn an HTTPS server that shuts down when the exit token fires.
    /// Returns `false` if TLS config could not be loaded.
    async fn spawn_tls_server(
        addr: &str,
        socket_addr: std::net::SocketAddr,
        cert_path: &str,
        key_path: &str,
        app: axum::Router,
        exit_token: CancellationToken,
    ) -> bool {
        let tls_config =
            match axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path).await {
                Ok(cfg) => cfg,
                Err(e) => {
                    tracing::error!("Failed to load worker TLS certificates: {}", e);
                    return false;
                }
            };
        tracing::info!("Worker (HTTPS) listening on {}", addr);
        let handle = axum_server::Handle::new();
        let handle_clone = handle.clone();
        tokio::spawn(async move {
            exit_token.cancelled().await;
            handle_clone.graceful_shutdown(Some(Duration::from_secs(10)));
        });
        tokio::spawn(async move {
            axum_server::bind_rustls(socket_addr, tls_config)
                .handle(handle)
                .serve(app.into_make_service())
                .await
                .unwrap_or_else(|e| tracing::error!("Worker HTTPS server error: {}", e));
        });
        true
    }

    /// Spawn a plain HTTP server that shuts down when the exit token fires.
    /// Returns `false` if the address could not be bound.
    async fn spawn_plain_server(
        addr: &str,
        socket_addr: std::net::SocketAddr,
        app: axum::Router,
        exit_token: CancellationToken,
    ) -> bool {
        let listener = match tokio::net::TcpListener::bind(&socket_addr).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!("Failed to bind worker HTTP server on {}: {}", addr, e);
                return false;
            }
        };
        tracing::info!("Worker (HTTP) listening on {}", addr);
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move { exit_token.cancelled().await })
                .await
                .unwrap_or_else(|e| tracing::error!("Worker HTTP server error: {}", e));
        });
        true
    }

    /// Bind and spawn the HTTP (or HTTPS) control server, hooked to the exit token.
    /// Returns `false` if the server could not be started (address parse or TLS error).
    fn app_state(&self, reload_tx: Option<mpsc::Sender<()>>) -> Arc<server::AppState> {
        Arc::new(server::AppState {
            jobs: Arc::clone(&self.jobs),
            schedule_queue: Arc::clone(&self.schedule_queue),
            semaphore: Arc::clone(&self.semaphore),
            running: Arc::clone(&self.running),
            concurrent: self.concurrent,
            reload_tx,
            metrics: Arc::clone(&self.metrics),
        })
    }

    /// Pushes metrics until the worker exits.
    #[cfg(feature = "push")]
    fn start_push(&self, state: &Arc<server::AppState>) {
        let client = self.http_client.clone().unwrap_or_default();
        let pushes = metrics::push(state, &client, &self.name());
        let exit = self.exit_token.clone();
        tokio::spawn(async move {
            exit.cancelled().await;
            pushes.iter().for_each(tokio::task::JoinHandle::abort);
        });
    }

    async fn start_http_server(&self, state: Arc<server::AppState>) -> bool {
        let app = server::make_http_server(state);
        let listen_addr = self
            .cfg
            .server
            .as_ref()
            .and_then(|s| s.listen_addr.clone())
            .unwrap_or_else(|| "127.0.0.1".to_string());
        let listen_port = self
            .cfg
            .server
            .as_ref()
            .and_then(|s| s.listen_port)
            .unwrap_or(6000);
        let addr = format!("{}:{}", listen_addr, listen_port);
        let socket_addr: std::net::SocketAddr = match addr.parse() {
            Ok(a) => a,
            Err(e) => {
                tracing::error!("Failed to parse worker address '{}': {}", addr, e);
                return false;
            }
        };

        let tls_paths = self.cfg.server.as_ref().and_then(|s| {
            let cert = s.ssl_cert.as_deref().filter(|c| !c.is_empty())?;
            let key = s.ssl_key.as_deref().filter(|k| !k.is_empty())?;
            Some((cert.to_string(), key.to_string()))
        });

        if let Some((cert_path, key_path)) = tls_paths {
            Self::spawn_tls_server(
                &addr,
                socket_addr,
                &cert_path,
                &key_path,
                app,
                self.exit_token.clone(),
            )
            .await
        } else {
            Self::spawn_plain_server(&addr, socket_addr, app, self.exit_token.clone()).await
        }
    }

    /// Spawn the task that relays `JobMessage`s from job actors to the manager
    /// and re-schedules jobs whose `schedule` flag is set.
    async fn start_message_relay(&self) {
        let rx = {
            let mut guard = self.manager_rx.lock().await;
            guard.take()
        };
        let Some(mut rx) = rx else { return };

        let http_client = self.http_client.clone();
        let cfg = Arc::clone(&self.cfg);
        let worker_name = self.name();
        let schedule_queue = Arc::clone(&self.schedule_queue);
        let jobs_handle = Arc::clone(&self.jobs);
        let drain = self.drain.clone();
        let reach = Arc::clone(&self.reach);

        let relay = tokio::spawn(async move {
            loop {
                let msg = tokio::select! {
                    biased;
                    m = rx.recv() => m,
                    () = drain.cancelled() => rx.try_recv().ok(),
                };
                let Some(msg) = msg else { break };
                let (Some(client), Some(manager_cfg)) = (&http_client, &cfg.manager) else {
                    requeue_if_needed(&msg, &jobs_handle, &schedule_queue).await;
                    continue;
                };

                let state = jobs_handle
                    .read()
                    .await
                    .get(&msg.name)
                    .map(MirrorJob::state);
                if matches!(state, Some(job::STATE_PAUSED | job::STATE_DISABLED)) {
                    tracing::info!(
                        "Job {} is stopped, skip reporting {:?}",
                        msg.name,
                        msg.status
                    );
                    continue;
                }

                let smsg = hustsync_internal::msg::MirrorStatus {
                    name: msg.name.clone(),
                    worker: worker_name.clone(),
                    upstream: msg.upstream.clone(),
                    size: msg.size.clone().unwrap_or_else(|| "unknown".to_string()),
                    error_msg: msg.msg.clone(),
                    last_update: ZERO_TIME,
                    last_started: ZERO_TIME,
                    last_ended: ZERO_TIME,
                    next_scheduled: ZERO_TIME,
                    status: msg.status,
                    is_master: msg.is_master,
                };

                let api_bases = resolve_api_bases(manager_cfg);

                // Status push: broadcast to every configured manager.
                let mut status_sent = false;
                for root in &api_bases {
                    let url = format_manager_url(
                        root,
                        &format!("workers/{}/jobs/{}", worker_name, msg.name),
                    );
                    let mut req = client.post(&url).json(&smsg);
                    if msg.retrying {
                        req = req.header("x-hustsync-retrying", "1");
                    }
                    match req.send().await {
                        Ok(resp) if resp.status().is_success() => {
                            reach.ok(root);
                            status_sent = true;
                        }
                        Ok(resp) => {
                            reach.fail(root, &format!("HTTP {}", resp.status()));
                            tracing::warn!("Status push to {} returned {}", url, resp.status());
                        }
                        Err(e) => {
                            reach.fail(root, &e);
                            tracing::warn!("Status push to {} failed: {}", url, e);
                        }
                    }
                }
                if !status_sent {
                    tracing::error!("Failed to push status for {} to any manager", msg.name);
                }

                requeue_if_needed(&msg, &jobs_handle, &schedule_queue).await;

                // Push updated schedule snapshot. Extract jobs first, drop lock before
                // the network calls to avoid holding the mutex across await points.
                let sched_infos = schedule_queue.lock().await.get_jobs();
                let s: Vec<_> = sched_infos
                    .into_iter()
                    .map(|info| hustsync_internal::msg::MirrorSchedule {
                        name: info.job_name,
                        next_schedule: info.next_scheduled,
                    })
                    .collect();
                let sched_msg = hustsync_internal::msg::MirrorSchedules { schedules: s };

                // Schedule push: broadcast to every configured manager.
                let mut sched_sent = false;
                for root in &api_bases {
                    let url =
                        format_manager_url(root, &format!("workers/{}/schedules", worker_name));
                    match client.post(&url).json(&sched_msg).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            sched_sent = true;
                        }
                        Ok(resp) => {
                            tracing::warn!("Schedule push to {} returned {}", url, resp.status());
                        }
                        Err(e) => {
                            tracing::warn!("Schedule push to {} failed: {}", url, e);
                        }
                    }
                }
                if !sched_sent {
                    tracing::error!("Failed to push schedule to any manager");
                }
            }
        });
        *self.relay.lock().await = Some(relay);
    }

    /// Spawn the dispatch ticker that fires ready jobs every 5 seconds.
    fn start_dispatch_loop(&self) {
        let schedule_queue = Arc::clone(&self.schedule_queue);
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        let exit_token = self.exit_token.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let mut ready_jobs = Vec::new();
                        {
                            let mut queue = schedule_queue.lock().await;
                            while let Some(job) = queue.pop_if_ready() {
                                ready_jobs.push(job);
                            }
                        }
                        for job in ready_jobs {
                            let _ = job.send_ctrl(crate::job::CtrlAction::Start).await;
                        }
                    }
                    _ = exit_token.cancelled() => break,
                }
            }
        });
    }

    /// Send Halt to all job actors and join them, with no overall deadline, then give
    /// the relay up to 10 s to send what is queued.
    // The complexity lint over-counts here because it accumulates closure complexity
    // from `start_message_relay`'s spawned async block into this function's score.
    #[allow(clippy::cognitive_complexity)]
    async fn shutdown(&self) {
        tracing::info!("Worker exit signal received. Halting all jobs gracefully...");
        {
            let jobs = self.jobs.read().await;
            for (name, job) in jobs.iter() {
                if let Err(e) = job.send_ctrl(crate::job::CtrlAction::Halt).await {
                    tracing::debug!("Job {} channel closed before halt: {}", name, e);
                }
            }
        }
        let mut handles = self.job_handles.lock().await;
        while let Some(res) = handles.join_next().await {
            if let Err(e) = res {
                tracing::error!("Job actor panicked or cancelled: {}", e);
            }
        }
        self.drain.cancel();
        let relay = self.relay.lock().await.take();
        if let Some(relay) = relay {
            let abort = relay.abort_handle();
            if tokio::time::timeout(Duration::from_secs(10), relay)
                .await
                .is_err()
            {
                abort.abort();
                tracing::warn!("Gave up telling the manager the last job states");
            }
        }
        tracing::info!("Worker fully stopped.");
    }

    /// Disable and remove a job by name if it exists, awaiting its completion.
    async fn disable_and_remove_job(&self, name: &str) -> Option<u32> {
        let job = self.jobs.write().await.remove(name);
        if let Some(job) = job {
            let prev = job.state();
            let notified = job.disabled.notified();
            if job.send_ctrl(CtrlAction::Disable).await.is_ok() {
                notified.await;
            }
            return Some(prev);
        }
        None
    }

    /// Build provider + hooks for `m_cfg`, spawn actor, schedule it, and
    /// insert it into the jobs map. Disabled actors stay unscheduled; all other
    /// initial states, including paused, are queued at `now`.
    async fn spawn_mirror_from_cfg(
        &self,
        name: &str,
        m_cfg: &hustsync_config_parser::MirrorConfig,
        initial_state: u32,
    ) -> bool {
        let provider = match Self::create_provider(name, m_cfg, &self.cfg, self.cgroups.as_ref()) {
            Ok(p) => p,
            Err(e) => {
                tracing::error!("Failed to create provider for {}: {}", name, e);
                return false;
            }
        };

        let hooks = Self::build_hooks(m_cfg, &self.cfg);
        let (mut job, actor) = job::JobActor::new(
            name.to_owned(),
            self.manager_tx.clone(),
            Arc::clone(&self.semaphore),
            provider,
            hooks,
        );
        job.cron = m_cfg.cron.clone();
        let actor = actor.with_running(Arc::clone(&self.running));

        if initial_state == crate::job::STATE_DISABLED {
            job.set_state(crate::job::STATE_DISABLED);
        } else {
            // Paused jobs re-enter the queue at now (same as Go's stateNone path).
            let resolved = if initial_state == crate::job::STATE_PAUSED {
                crate::job::STATE_PAUSED
            } else {
                crate::job::STATE_NONE
            };
            job.set_state(resolved);
            if let Some(next) = initial_schedule_time(&job, chrono::Utc::now()) {
                self.schedule_queue.lock().await.add_job(next, job.clone());
            }
        }

        self.job_handles.lock().await.spawn(actor.run());
        self.jobs.write().await.insert(name.to_owned(), job);
        true
    }

    /// Remove mirrors dropped from the config.
    async fn apply_removed_mirrors(&self, removed: &[String]) {
        for name in removed {
            self.disable_and_remove_job(name).await;
            self.mirror_configs.write().await.remove(name);
            tracing::info!("Mirror {} removed by config reload", name);
        }
    }

    /// Rebuild mirrors whose config changed, preserving previous state.
    async fn apply_modified_mirrors(
        &self,
        modified: &[String],
        new_mirrors: &[hustsync_config_parser::MirrorConfig],
    ) {
        for name in modified {
            let prev = self.disable_and_remove_job(name).await;
            let Some(m_cfg) = new_mirrors.iter().find(|m| m.name.as_deref() == Some(name)) else {
                continue;
            };
            let state = prev.unwrap_or(crate::job::STATE_NONE);
            if self.spawn_mirror_from_cfg(name, m_cfg, state).await {
                self.mirror_configs
                    .write()
                    .await
                    .insert(name.clone(), m_cfg.clone());
                tracing::info!("Mirror {} reloaded by config reload", name);
            }
        }
    }

    /// Instantiate and schedule mirrors that appear only in the new config.
    async fn apply_added_mirrors(
        &self,
        added: &[String],
        new_mirrors: &[hustsync_config_parser::MirrorConfig],
    ) {
        for name in added {
            let Some(m_cfg) = new_mirrors.iter().find(|m| m.name.as_deref() == Some(name)) else {
                continue;
            };
            if self
                .spawn_mirror_from_cfg(name, m_cfg, crate::job::STATE_NONE)
                .await
            {
                self.mirror_configs
                    .write()
                    .await
                    .insert(name.clone(), m_cfg.clone());
                tracing::info!("Mirror {} added by config reload", name);
            }
        }
    }

    /// Apply a freshly-loaded mirror config slice to the running worker.
    ///
    /// Removed mirrors receive Disable and leave the jobs map. Only changed
    /// mirrors are rebuilt; unchanged mirrors retain their actor and schedule.
    /// Rebuilt disabled mirrors stay unscheduled; rebuilt paused mirrors retain
    /// that state initially but are queued immediately. New mirrors are queued
    /// immediately. This method does not reload the worker's global settings.
    pub async fn reload_mirror_config(
        &self,
        new_mirrors: Vec<hustsync_config_parser::MirrorConfig>,
    ) {
        tracing::info!("Reloading mirror configs");

        if let Err(e) = self.cfg.validate_snapshot_mirrors(&new_mirrors) {
            tracing::error!(
                "Rejecting mirror reload: invalid snapshot paths under active worker settings: {}",
                e
            );
            return;
        }

        let diff = {
            let old_configs = self.mirror_configs.read().await;
            diff_mirror_configs(&old_configs, &new_mirrors)
        };

        self.apply_removed_mirrors(&diff.removed).await;
        self.apply_modified_mirrors(&diff.modified, &new_mirrors)
            .await;
        self.apply_added_mirrors(&diff.added, &new_mirrors).await;
    }

    pub async fn run_with_reload_trigger(&self, reload_tx: Option<mpsc::Sender<()>>) {
        tracing::info!("Worker started.");
        tokio::select! {
            biased;
            () = self.exit_token.cancelled() => return self.shutdown().await,
            () = self.register_worker() => {}
        }

        let initial_statuses = tokio::select! {
            biased;
            () = self.exit_token.cancelled() => return,
            statuses = self.fetch_job_status() => statuses,
        };
        self.bootstrap_queue(initial_statuses).await;

        let state = self.app_state(reload_tx);
        if !self.start_http_server(Arc::clone(&state)).await {
            return;
        }
        #[cfg(feature = "push")]
        self.start_push(&state);

        self.start_message_relay().await;
        self.start_dispatch_loop();

        tokio::select! {
            () = self.exit_token.cancelled() => {}
            () = self.heartbeat() => {}
        }
        self.shutdown().await;
    }

    /// Re-registers every `[manager] heartbeat` seconds; never returns, and waits forever when it is unset.
    async fn heartbeat(&self) {
        let every = self.cfg.manager.as_ref().and_then(|m| m.heartbeat);
        let Some(secs) = every.filter(|s| *s > 0) else {
            return std::future::pending().await;
        };
        let mut tick = tokio::time::interval(Duration::from_secs(secs));
        tick.tick().await;
        loop {
            tick.tick().await;
            self.register_worker().await;
        }
    }

    pub async fn run(&self) {
        self.run_with_reload_trigger(None).await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU32;
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::{StatusCode, Uri};
    use axum::routing::any;
    use hustsync_config_parser::{
        ExecOnStatus, ExecOnStatusExtra, MirrorConfig, WorkerConfig, WorkerGlobalConfig,
        WorkerManagerConfig, WorkerServerConfig,
    };
    use hustsync_internal::status::SyncStatus;
    use tokio::sync::{Mutex, mpsc};
    use tokio::time::{Instant, sleep};

    use super::job::{CtrlAction, STATE_NONE};
    use super::{
        JobMessage, MirrorJob, Worker, diff_mirror_configs, resolve_api_bases,
        resolve_exec_commands,
    };

    type RequestLog = Arc<Mutex<Vec<String>>>;

    async fn record_path(State(log): State<RequestLog>, uri: Uri) -> StatusCode {
        log.lock().await.push(uri.path().to_string());
        StatusCode::OK
    }

    async fn spawn_recording_manager() -> (String, RequestLog, tokio::task::JoinHandle<()>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .fallback(any(record_path))
            .with_state(Arc::clone(&log));

        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (format!("http://{}", addr), log, handle)
    }

    async fn wait_for_paths(log: &RequestLog, expected: &[&str]) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let seen = log.lock().await.clone();
            if expected
                .iter()
                .all(|path| seen.iter().any(|got| got == path))
            {
                return;
            }

            if Instant::now() >= deadline {
                panic!("timed out waiting for paths {:?}; saw {:?}", expected, seen);
            }

            sleep(Duration::from_millis(10)).await;
        }
    }

    fn worker_config_with_managers(manager_urls: Vec<String>) -> WorkerConfig {
        WorkerConfig {
            global: Some(WorkerGlobalConfig {
                name: Some("broadcast-worker".to_string()),
                ..WorkerGlobalConfig::default()
            }),
            manager: Some(WorkerManagerConfig {
                api_base: None,
                api_base_list: Some(manager_urls),
                token: Some("token".to_string()),
                ca_cert: Some("".to_string()),
                heartbeat: None,
            }),
            server: Some(WorkerServerConfig {
                hostname: Some("localhost".to_string()),
                listen_addr: Some("127.0.0.1".to_string()),
                listen_port: Some(6000),
                ssl_cert: Some("".to_string()),
                ssl_key: Some("".to_string()),
            }),
            mirrors: None,
            ..WorkerConfig::default()
        }
    }

    fn make_mirror_job(name: &str) -> (MirrorJob, mpsc::Receiver<CtrlAction>) {
        let (tx, rx) = mpsc::channel(32);
        let job = MirrorJob {
            name: name.into(),
            tx,
            state: Arc::new(AtomicU32::new(STATE_NONE)),
            disabled: Arc::new(tokio::sync::Notify::new()),
            interval: tokio::time::Duration::from_secs(60),
            cron: None,
            is_daemon: false,
        };
        (job, rx)
    }

    fn command_mirror(name: &str, command: &str) -> MirrorConfig {
        MirrorConfig {
            name: Some(name.to_string()),
            provider: Some("command".to_string()),
            command: Some(command.to_string()),
            ..MirrorConfig::default()
        }
    }

    fn worker_with_mirrors(mirrors: Vec<MirrorConfig>) -> WorkerConfig {
        WorkerConfig {
            manager: None,
            mirrors: Some(mirrors),
            ..WorkerConfig::default()
        }
    }

    fn make_cfg(api_base: Option<&str>, api_base_list: Option<Vec<&str>>) -> WorkerManagerConfig {
        WorkerManagerConfig {
            api_base: api_base.map(String::from),
            api_base_list: api_base_list.map(|v| v.into_iter().map(String::from).collect()),
            token: None,
            ca_cert: None,
            heartbeat: None,
        }
    }

    #[test]
    fn resolve_prefers_api_base_list_when_set() {
        let cfg = make_cfg(
            Some("http://old:12345"),
            Some(vec!["http://m1:14242", "http://m2:14242"]),
        );
        let bases = resolve_api_bases(&cfg);
        assert_eq!(bases, vec!["http://m1:14242", "http://m2:14242"]);
    }

    #[test]
    fn resolve_falls_back_to_api_base_csv() {
        let cfg = make_cfg(Some("http://m1:12345, http://m2:12345"), None);
        let bases = resolve_api_bases(&cfg);
        assert_eq!(bases, vec!["http://m1:12345", "http://m2:12345"]);
    }

    #[test]
    fn resolve_empty_api_base_list_falls_back_to_api_base() {
        let cfg = make_cfg(Some("http://m1:12345"), Some(vec![]));
        let bases = resolve_api_bases(&cfg);
        assert_eq!(bases, vec!["http://m1:12345"]);
    }

    #[test]
    fn resolve_defaults_when_both_absent() {
        let cfg = make_cfg(None, None);
        let bases = resolve_api_bases(&cfg);
        assert_eq!(bases, vec!["http://localhost:14242"]);
    }

    #[test]
    fn resolve_single_api_base_no_csv() {
        let cfg = make_cfg(Some("http://manager:14242"), None);
        let bases = resolve_api_bases(&cfg);
        assert_eq!(bases, vec!["http://manager:14242"]);
    }

    #[test]
    fn diff_mirror_configs_unchanged_same_name_is_not_modified() {
        let mirror = command_mirror("archlinux", "true");
        let old = HashMap::from([("archlinux".to_string(), mirror.clone())]);

        let diff = diff_mirror_configs(&old, &[mirror]);

        assert!(diff.added.is_empty());
        assert!(diff.removed.is_empty());
        assert!(diff.modified.is_empty());
    }

    #[test]
    fn diff_mirror_configs_only_marks_changed_same_name_modified() {
        let old_mirror = command_mirror("archlinux", "true");
        let new_mirror = command_mirror("archlinux", "false");
        let old = HashMap::from([("archlinux".to_string(), old_mirror)]);

        let diff = diff_mirror_configs(&old, &[new_mirror]);

        assert!(diff.added.is_empty());
        assert!(diff.removed.is_empty());
        assert_eq!(diff.modified, vec!["archlinux"]);
    }

    #[test]
    fn diff_mirror_configs_reports_added_and_removed() {
        let old = HashMap::from([("old".to_string(), command_mirror("old", "true"))]);
        let new_mirror = command_mirror("new", "true");

        let diff = diff_mirror_configs(&old, &[new_mirror]);

        assert_eq!(diff.added, vec!["new"]);
        assert_eq!(diff.removed, vec!["old"]);
        assert!(diff.modified.is_empty());
    }

    #[tokio::test]
    async fn reload_unchanged_mirror_keeps_existing_job() {
        let mirror = command_mirror("archlinux", "true");
        let worker = Worker::new(worker_with_mirrors(vec![mirror.clone()])).unwrap();
        let before_state = {
            let jobs = worker.jobs.read().await;
            Arc::clone(&jobs.get("archlinux").unwrap().state)
        };

        worker.reload_mirror_config(vec![mirror]).await;

        let after_state = {
            let jobs = worker.jobs.read().await;
            Arc::clone(&jobs.get("archlinux").unwrap().state)
        };
        assert!(Arc::ptr_eq(&before_state, &after_state));

        worker.shutdown().await;
    }

    #[tokio::test]
    async fn reload_changed_mirror_rebuilds_existing_job() {
        let mirror = command_mirror("archlinux", "true");
        let worker = Worker::new(worker_with_mirrors(vec![mirror])).unwrap();
        let before_state = {
            let jobs = worker.jobs.read().await;
            Arc::clone(&jobs.get("archlinux").unwrap().state)
        };

        worker
            .reload_mirror_config(vec![command_mirror("archlinux", "false")])
            .await;

        let after_state = {
            let jobs = worker.jobs.read().await;
            Arc::clone(&jobs.get("archlinux").unwrap().state)
        };
        assert!(!Arc::ptr_eq(&before_state, &after_state));

        worker.shutdown().await;
    }

    #[tokio::test]
    async fn register_worker_broadcasts_to_all_manager_bases() {
        let (manager_a, log_a, handle_a) = spawn_recording_manager().await;
        let (manager_b, log_b, handle_b) = spawn_recording_manager().await;
        let worker = Worker::new(worker_config_with_managers(vec![manager_a, manager_b])).unwrap();

        worker.register_worker().await;

        wait_for_paths(&log_a, &["/workers"]).await;
        wait_for_paths(&log_b, &["/workers"]).await;

        handle_a.abort();
        handle_b.abort();
    }

    #[tokio::test]
    async fn relay_broadcasts_status_and_schedule_to_all_manager_bases() {
        let (manager_a, log_a, handle_a) = spawn_recording_manager().await;
        let (manager_b, log_b, handle_b) = spawn_recording_manager().await;
        let worker = Worker::new(worker_config_with_managers(vec![manager_a, manager_b])).unwrap();

        let (job, _rx) = make_mirror_job("archlinux");
        worker
            .jobs
            .write()
            .await
            .insert("archlinux".to_string(), job);
        worker.start_message_relay().await;

        worker
            .manager_tx
            .send(JobMessage {
                status: SyncStatus::Success,
                name: "archlinux".to_string(),
                msg: String::new(),
                schedule: true,
                upstream: "rsync://mirror.example/archlinux/".to_string(),
                size: Some("1".to_string()),
                is_master: true,
                retrying: false,
            })
            .await
            .unwrap();

        let expected = [
            "/workers/broadcast-worker/jobs/archlinux",
            "/workers/broadcast-worker/schedules",
        ];
        wait_for_paths(&log_a, &expected).await;
        wait_for_paths(&log_b, &expected).await;

        handle_a.abort();
        handle_b.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_reports_interrupted_jobs_before_exit()
    -> Result<(), Box<dyn std::error::Error>> {
        type Bodies = Arc<Mutex<Vec<(String, serde_json::Value)>>>;

        async fn record(State(log): State<Bodies>, uri: Uri, body: String) -> StatusCode {
            let json = serde_json::from_str(&body).unwrap_or_default();
            log.lock().await.push((uri.path().to_string(), json));
            StatusCode::OK
        }

        async fn last(log: &Bodies, path: &str) -> Option<serde_json::Value> {
            let log = log.lock().await;
            log.iter()
                .rev()
                .find(|(p, _)| p == path)
                .map(|(_, v)| v.clone())
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let log = Bodies::default();
        let app = axum::Router::new()
            .fallback(any(record))
            .with_state(Arc::clone(&log));
        let manager = tokio::spawn(axum::serve(listener, app).into_future());

        let tmp = tempfile::tempdir()?;
        let dir = |d: &str| Some(tmp.path().join(d).to_string_lossy().into_owned());
        let mut cfg = worker_config_with_managers(vec![url]);
        cfg.global = Some(WorkerGlobalConfig {
            mirror_dir: dir("data"),
            log_dir: dir("log"),
            ..cfg.global.unwrap_or_default()
        });
        cfg.server = Some(WorkerServerConfig {
            listen_port: Some(0),
            ..cfg.server.unwrap_or_default()
        });
        cfg.mirrors = Some(vec![command_mirror("slow", "sleep 30")]);
        let worker = Arc::new(Worker::new(cfg)?);
        let run = tokio::spawn({
            let w = Arc::clone(&worker);
            async move { w.run().await }
        });

        let path = "/workers/broadcast-worker/jobs/slow";
        tokio::time::timeout(Duration::from_secs(10), async {
            while last(&log, path)
                .await
                .is_none_or(|v| v["status"] != "syncing")
            {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;

        worker.exit_token.cancel();
        tokio::time::timeout(Duration::from_secs(8), run).await??;
        let status = last(&log, path).await.ok_or("no status")?;
        assert_eq!(status["status"], "failed", "{status}");
        assert_eq!(status["error_msg"], "worker stopped", "{status}");
        manager.abort();
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_preserves_stopped_suppression_while_draining()
    -> Result<(), Box<dyn std::error::Error>> {
        type Bodies = Arc<Mutex<Vec<(String, serde_json::Value)>>>;

        #[derive(Clone)]
        struct GateState {
            log: Bodies,
            gate: Arc<tokio::sync::Notify>,
            slow_hit: Arc<tokio::sync::Notify>,
            gated: Arc<std::sync::atomic::AtomicBool>,
        }

        async fn record(State(st): State<GateState>, uri: Uri, body: String) -> StatusCode {
            if uri.path().ends_with("/jobs/slow")
                && !st.gated.swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                st.slow_hit.notify_waiters();
                st.gate.notified().await;
            }
            let json = serde_json::from_str(&body).unwrap_or_default();
            st.log.lock().await.push((uri.path().to_string(), json));
            StatusCode::OK
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let log = Bodies::default();
        let gate = Arc::new(tokio::sync::Notify::new());
        let slow_hit = Arc::new(tokio::sync::Notify::new());
        let gated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let app = axum::Router::new()
            .fallback(any(record))
            .with_state(GateState {
                log: Arc::clone(&log),
                gate: Arc::clone(&gate),
                slow_hit: Arc::clone(&slow_hit),
                gated,
            });
        let manager = tokio::spawn(axum::serve(listener, app).into_future());

        let tmp = tempfile::tempdir()?;
        let dir = |d: &str| Some(tmp.path().join(d).to_string_lossy().into_owned());
        let mut cfg = worker_config_with_managers(vec![url]);
        cfg.global = Some(WorkerGlobalConfig {
            mirror_dir: dir("data"),
            log_dir: dir("log"),
            ..cfg.global.unwrap_or_default()
        });
        cfg.server = Some(WorkerServerConfig {
            listen_port: Some(0),
            ..cfg.server.unwrap_or_default()
        });
        cfg.mirrors = Some(vec![
            command_mirror("slow", "sleep 30"),
            command_mirror("stopped", "sleep 30"),
        ]);
        let worker = Arc::new(Worker::new(cfg)?);
        let run = tokio::spawn({
            let w = Arc::clone(&worker);
            async move { w.run().await }
        });

        // Wait until the dispatch ticker has fired and the relay is blocked on `slow`.
        tokio::time::timeout(Duration::from_secs(10), slow_hit.notified()).await?;

        // Pause the second job while the relay is blocked on the first message.
        let stopped_job = worker.jobs.read().await.get("stopped").cloned();
        if let Some(job) = stopped_job {
            let _ = job.send_ctrl(crate::job::CtrlAction::Stop).await;
            tokio::time::timeout(Duration::from_secs(5), async {
                while job.state() != crate::job::STATE_PAUSED {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
        }
        let _ = worker
            .manager_tx
            .send(JobMessage {
                status: hustsync_internal::status::SyncStatus::Success,
                name: "stopped".into(),
                msg: String::new(),
                schedule: false,
                upstream: "https://example.invalid/".into(),
                size: None,
                is_master: true,
                retrying: false,
            })
            .await;

        worker.exit_token.cancel();
        gate.notify_waiters();
        tokio::time::timeout(Duration::from_secs(8), run).await??;

        let entries = log.lock().await.clone();
        assert!(
            !entries.iter().any(|(p, v)| {
                p == "/workers/broadcast-worker/jobs/stopped" && v["status"] == "success"
            }),
            "paused job leaked report during drain: {entries:?}"
        );
        manager.abort();
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_does_not_report_failed_for_queued_job()
    -> Result<(), Box<dyn std::error::Error>> {
        type Bodies = Arc<Mutex<Vec<(String, serde_json::Value)>>>;

        async fn record(State(log): State<Bodies>, uri: Uri, body: String) -> StatusCode {
            let json = serde_json::from_str(&body).unwrap_or_default();
            log.lock().await.push((uri.path().to_string(), json));
            StatusCode::OK
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let log = Bodies::default();
        let app = axum::Router::new()
            .fallback(any(record))
            .with_state(Arc::clone(&log));
        let manager = tokio::spawn(axum::serve(listener, app).into_future());

        let tmp = tempfile::tempdir()?;
        let dir = |d: &str| Some(tmp.path().join(d).to_string_lossy().into_owned());
        let mut cfg = worker_config_with_managers(vec![url]);
        cfg.global = Some(WorkerGlobalConfig {
            concurrent: Some(1),
            mirror_dir: dir("data"),
            log_dir: dir("log"),
            ..cfg.global.unwrap_or_default()
        });
        cfg.server = Some(WorkerServerConfig {
            listen_port: Some(0),
            ..cfg.server.unwrap_or_default()
        });
        cfg.mirrors = Some(vec![
            command_mirror("slow", "sleep 30"),
            command_mirror("queued", "sleep 30"),
        ]);
        let worker = Arc::new(Worker::new(cfg)?);
        let run = tokio::spawn({
            let w = Arc::clone(&worker);
            async move { w.run().await }
        });

        let first_path = "/workers/broadcast-worker/jobs/slow";
        let second_path = "/workers/broadcast-worker/jobs/queued";
        let running_path = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                {
                    let guard = log.lock().await;
                    if let Some((p, _)) = guard.iter().find(|(p, v)| {
                        (p == first_path || p == second_path) && v["status"] == "syncing"
                    }) {
                        break p.clone();
                    }
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let waiting_name = if running_path == first_path {
            "queued"
        } else {
            "slow"
        };
        let waiting_path = if running_path == first_path {
            second_path
        } else {
            first_path
        };

        // Ensure the other mirror is queued waiting for the single permit.
        let queued_job = worker.jobs.read().await.get(waiting_name).cloned();
        if let Some(q) = queued_job {
            let _ = q.send_ctrl(crate::job::CtrlAction::Start).await;
            sleep(Duration::from_millis(100)).await;
        }

        worker.exit_token.cancel();
        tokio::time::timeout(Duration::from_secs(8), run).await??;

        let entries = log.lock().await.clone();
        assert!(
            entries.iter().any(|(p, v)| p == &running_path
                && v["status"] == "failed"
                && v["error_msg"] == "worker stopped"),
            "running job did not report worker stopped: {entries:?}"
        );
        assert!(
            !entries
                .iter()
                .any(|(p, v)| p == waiting_path && v["status"] == "failed"),
            "queued job that never started reported failed: {entries:?}"
        );
        manager.abort();
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn snapshot_hooks_run_before_working_dir() {
        let cfg = WorkerConfig {
            zfs: Some(hustsync_config_parser::WorkerZfsConfig {
                enable: Some(true),
                zpool: Some("tank".into()),
            }),
            btrfs_snapshot: Some(hustsync_config_parser::WorkerBtrfsSnapshotConfig {
                enable: Some(true),
                snapshot_path: Some("/srv/publish".into()),
            }),
            ..WorkerConfig::default()
        };
        let hooks = Worker::build_hooks(&command_mirror("m", "true"), &cfg);
        let names: Vec<_> = hooks.iter().take(3).map(|h| h.name()).collect();
        assert_eq!(names, ["zfs", "btrfs_snapshot", "working_dir"]);
    }

    #[tokio::test]
    async fn reload_rejects_snapshot_collision_under_active_global_root()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut a = command_mirror("a", "true");
        a.mirror_dir = Some("/srv/work/a".into());
        let cfg = WorkerConfig {
            btrfs_snapshot: Some(hustsync_config_parser::WorkerBtrfsSnapshotConfig {
                enable: Some(true),
                snapshot_path: Some("/srv/publish".into()),
            }),
            mirrors: Some(vec![a.clone()]),
            ..WorkerConfig::default()
        };
        let worker = Worker::new(cfg)?;

        // Mirror b explicitly targets a's active snapshot under the retained global root.
        let mut b_collide = command_mirror("b", "true");
        b_collide.mirror_dir = Some("/srv/work/b".into());
        b_collide.snapshot_path = Some("/srv/publish/a".into());
        worker
            .reload_mirror_config(vec![a.clone(), b_collide])
            .await;
        assert_eq!(worker.jobs.read().await.len(), 1);
        assert!(worker.jobs.read().await.contains_key("a"));
        assert_eq!(worker.mirror_configs.read().await.len(), 1);

        // Mirror b's working directory overlaps a's staging path under the retained global root.
        let mut b_bad_wdir = command_mirror("b", "true");
        b_bad_wdir.mirror_dir = Some("/srv/publish/.a.new".into());
        b_bad_wdir.snapshot_path = Some("/srv/publish/b".into());
        worker
            .reload_mirror_config(vec![a.clone(), b_bad_wdir])
            .await;
        assert_eq!(worker.jobs.read().await.len(), 1);
        assert!(worker.jobs.read().await.contains_key("a"));

        // Disjoint working directory and snapshot path succeed.
        let mut b_ok = command_mirror("b", "true");
        b_ok.mirror_dir = Some("/srv/work/b".into());
        b_ok.snapshot_path = Some("/srv/publish/b".into());
        worker.reload_mirror_config(vec![a, b_ok]).await;
        assert_eq!(worker.jobs.read().await.len(), 2);
        assert!(worker.jobs.read().await.contains_key("b"));
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_registers_again_while_the_worker_runs()
    -> Result<(), Box<dyn std::error::Error>> {
        let (manager, log, handle) = spawn_recording_manager().await;
        let mut cfg = worker_config_with_managers(vec![manager]);
        cfg.manager.as_mut().ok_or("no manager table")?.heartbeat = Some(1);
        let worker = Worker::new(cfg)?;
        let twice = async {
            while log.lock().await.iter().filter(|p| *p == "/workers").count() < 2 {
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            () = worker.heartbeat() => return Err("heartbeat returned".into()),
            done = tokio::time::timeout(Duration::from_secs(10), twice) => done?,
        }
        handle.abort();
        Ok(())
    }

    #[tokio::test]
    async fn schedule_post_failure_does_not_mark_manager_unreachable()
    -> Result<(), Box<dyn std::error::Error>> {
        use axum::{Router, http::StatusCode, routing::post};
        let app = Router::new()
            .route(
                "/workers/:worker/jobs/:mirror",
                post(|| async { StatusCode::OK }),
            )
            .route(
                "/workers/:worker/schedules",
                post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let mgr = format!("http://{}", listener.local_addr()?);
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let worker = Worker::new(worker_config_with_managers(vec![mgr.clone()]))?;
        let (job, _rx) = make_mirror_job("archlinux");
        worker.jobs.write().await.insert("archlinux".into(), job);
        worker.start_message_relay().await;
        worker
            .manager_tx
            .send(JobMessage {
                status: SyncStatus::Success,
                name: "archlinux".into(),
                msg: String::new(),
                schedule: false,
                upstream: String::new(),
                size: None,
                is_master: true,
                retrying: false,
            })
            .await?;

        let link = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some((_, l)) = worker.reach.all().into_iter().find(|(m, _)| m == &mgr) {
                    return l;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        sleep(Duration::from_millis(50)).await;
        let final_link = worker
            .reach
            .all()
            .into_iter()
            .find(|(m, _)| m == &mgr)
            .map(|(_, l)| l)
            .ok_or("missing reach entry")?;
        assert!(link.up && final_link.up && final_link.failures == 0);
        srv.abort();
        Ok(())
    }

    #[tokio::test]
    async fn relay_tracks_each_manager_on_its_own() -> Result<(), Box<dyn std::error::Error>> {
        let (up, _log, handle) = spawn_recording_manager().await;
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let down = format!("http://{}", gone.local_addr()?);
        drop(gone);
        let worker = Worker::new(worker_config_with_managers(vec![up.clone(), down.clone()]))?;
        let (job, _rx) = make_mirror_job("archlinux");
        worker.jobs.write().await.insert("archlinux".into(), job);
        worker.start_message_relay().await;
        worker
            .manager_tx
            .send(JobMessage {
                status: SyncStatus::Success,
                name: "archlinux".into(),
                msg: String::new(),
                schedule: false,
                upstream: String::new(),
                size: None,
                is_master: true,
                retrying: false,
            })
            .await?;

        let links = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let links: HashMap<_, _> = worker.reach.all().into_iter().collect();
                if links.len() == 2 {
                    return links;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        assert!(links[&up].up && links[&up].last_ok.is_some());
        assert!(!links[&down].up && links[&down].failures > 0);
        handle.abort();
        Ok(())
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn worker_with_global(success: &[&str], failure: &[&str]) -> WorkerConfig {
        WorkerConfig {
            global: Some(WorkerGlobalConfig {
                exec_on_status: Some(ExecOnStatus {
                    exec_on_success: Some(strings(success)),
                    exec_on_failure: Some(strings(failure)),
                }),
                ..WorkerGlobalConfig::default()
            }),
            ..WorkerConfig::default()
        }
    }

    fn mirror_with_exec(
        success: Option<&[&str]>,
        failure: Option<&[&str]>,
        success_extra: Option<&[&str]>,
        failure_extra: Option<&[&str]>,
    ) -> MirrorConfig {
        MirrorConfig {
            exec_on_status: Some(ExecOnStatus {
                exec_on_success: success.map(strings),
                exec_on_failure: failure.map(strings),
            }),
            exec_on_status_extra: Some(ExecOnStatusExtra {
                exec_on_success_extra: success_extra.map(strings),
                exec_on_failure_extra: failure_extra.map(strings),
            }),
            ..MirrorConfig::default()
        }
    }

    #[test]
    fn exec_commands_fall_back_to_global_when_mirror_unset() {
        let worker = worker_with_global(&["global-success"], &["global-failure"]);
        let mirror = mirror_with_exec(None, None, None, None);

        let (success, failure) = resolve_exec_commands(&mirror, &worker);

        assert_eq!(success, strings(&["global-success"]));
        assert_eq!(failure, strings(&["global-failure"]));
    }

    #[test]
    fn exec_commands_mirror_non_empty_list_overrides_global() {
        let worker = worker_with_global(&["global-success"], &["global-failure"]);
        let mirror = mirror_with_exec(
            Some(&["mirror-success"]),
            Some(&["mirror-failure"]),
            None,
            None,
        );

        let (success, failure) = resolve_exec_commands(&mirror, &worker);

        assert_eq!(success, strings(&["mirror-success"]));
        assert_eq!(failure, strings(&["mirror-failure"]));
    }

    #[test]
    fn exec_commands_empty_mirror_list_falls_back_to_global() {
        let worker = worker_with_global(&["global-success"], &["global-failure"]);
        let mirror = mirror_with_exec(Some(&[]), Some(&[]), None, None);

        let (success, failure) = resolve_exec_commands(&mirror, &worker);

        assert_eq!(success, strings(&["global-success"]));
        assert_eq!(failure, strings(&["global-failure"]));
    }

    #[test]
    fn exec_commands_extra_appends_after_selected_base() {
        let worker = worker_with_global(&["global-success"], &["global-failure"]);
        let mirror = mirror_with_exec(
            Some(&["mirror-success"]),
            None,
            Some(&["extra-success"]),
            Some(&["extra-failure"]),
        );

        let (success, failure) = resolve_exec_commands(&mirror, &worker);

        assert_eq!(success, strings(&["mirror-success", "extra-success"]));
        assert_eq!(failure, strings(&["global-failure", "extra-failure"]));
    }

    #[tokio::test]
    async fn build_hooks_wires_mirror_over_global_log_retention()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let g_cfg = WorkerConfig {
            global: Some(hustsync_config_parser::WorkerGlobalConfig {
                log_retention: Some(4),
                ..Default::default()
            }),
            ..Default::default()
        };
        let m_cfg = MirrorConfig {
            name: Some("m".into()),
            log_retention: Some(2),
            ..Default::default()
        };
        let chain = Worker::build_hooks(&m_cfg, &g_cfg);
        let log_dir = tmp.path().join("log");
        let work_dir = tmp.path().join("work");
        std::fs::create_dir_all(&log_dir)?;
        for s in [10u64, 20, 30, 40] {
            let f = std::fs::File::create(log_dir.join(format!("m_old_{s}.log")))?;
            f.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(s))?;
        }
        let mut ctx = crate::hooks::HookCtx {
            mirror_name: "m".into(),
            working_dir: work_dir,
            upstream_url: "rsync://up.test/m/".into(),
            log_dir: log_dir.clone(),
            log_file: log_dir.join("m_placeholder.log"),
            attempt: 1,
            env: HashMap::new(),
        };
        for h in &chain {
            h.pre_exec(&mut ctx).await?;
        }
        let kept = std::fs::read_dir(&log_dir)?
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| n.starts_with("m_") && n.ends_with(".log"))
            .count();
        assert_eq!(kept, 2);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn build_hooks_places_zfs_before_working_dir() {
        let g_cfg = WorkerConfig {
            zfs: Some(hustsync_config_parser::WorkerZfsConfig {
                enable: Some(true),
                zpool: Some("tank/m".into()),
            }),
            ..Default::default()
        };
        let m_cfg = MirrorConfig {
            name: Some("m".into()),
            ..Default::default()
        };
        let chain = Worker::build_hooks(&m_cfg, &g_cfg);
        let names: Vec<&str> = chain.iter().map(|h| h.name()).collect();
        assert_eq!(names, vec!["zfs", "working_dir", "loglimit"]);
    }

    #[test]
    fn worker_name_matches_registration_and_keeps_distinct_cgroup_prefixes() {
        let make = |name: Option<&str>| WorkerConfig {
            global: Some(WorkerGlobalConfig {
                name: name.map(str::to_owned),
                ..WorkerGlobalConfig::default()
            }),
            ..WorkerConfig::default()
        };
        assert_eq!(
            super::worker_name(&WorkerConfig::default()),
            "default_worker"
        );
        assert_eq!(super::worker_name(&make(None)), "default_worker");
        assert_eq!(super::worker_name(&make(Some(""))), "default_worker");
        assert_eq!(super::worker_name(&make(Some("default"))), "default");
        assert_eq!(super::worker_name(&make(Some(" w1 "))), " w1 ");
        assert_eq!(super::worker_name(&make(Some("   "))), "   ");

        #[cfg(target_os = "linux")]
        {
            let prefixes: std::collections::HashSet<_> =
                ["default_worker", "default", "w1", " w1 ", "   "]
                    .into_iter()
                    .map(crate::cgroup::worker_prefix)
                    .collect();
            assert_eq!(prefixes.len(), 5);
        }
    }

    #[tokio::test]
    async fn resident_job_ignores_cron_on_initial_and_reload_schedule()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let mirror_dir = tmp.path().join("mirrors");
        let log_dir = tmp.path().join("logs");
        let src_dir = tmp.path().join("src");
        std::fs::create_dir_all(&mirror_dir)?;
        std::fs::create_dir_all(&log_dir)?;
        std::fs::create_dir_all(&src_dir)?;

        let cron: hustsync_config_parser::Cron = "0 0 1 1 *".parse()?;
        let now = chrono::Utc::now();
        let next_cron = cron
            .find_next_occurrence(&now.with_timezone(&chrono::Local), false)?
            .to_utc();
        assert!(next_cron - now > chrono::TimeDelta::hours(12));

        let m_cfg = MirrorConfig {
            name: Some("edge".into()),
            provider: Some("lsyncd".into()),
            upstream: Some(src_dir.to_string_lossy().into_owned()),
            mirror_dir: Some(mirror_dir.to_string_lossy().into_owned()),
            log_dir: Some(log_dir.to_string_lossy().into_owned()),
            cron: Some(cron.clone()),
            ..MirrorConfig::default()
        };

        let w_cfg = WorkerConfig {
            global: Some(WorkerGlobalConfig {
                name: Some("resident-cron-test".into()),
                mirror_dir: Some(mirror_dir.to_string_lossy().into_owned()),
                log_dir: Some(log_dir.to_string_lossy().into_owned()),
                ..WorkerGlobalConfig::default()
            }),
            ..WorkerConfig::default()
        };

        let worker = Worker::new(w_cfg)?;
        let (mut daemon_job, _rx) = make_mirror_job("initial");
        daemon_job.cron = Some(cron);
        daemon_job.is_daemon = true;
        worker
            .jobs
            .write()
            .await
            .insert("initial".into(), daemon_job);

        worker.bootstrap_queue(Vec::new()).await;
        assert!(
            worker
                .spawn_mirror_from_cfg("edge", &m_cfg, crate::job::STATE_NONE)
                .await
        );

        let jobs = worker.schedule_queue.lock().await.get_jobs();
        let deadline = chrono::Utc::now() + chrono::TimeDelta::seconds(10);
        for name in ["initial", "edge"] {
            let scheduled = jobs
                .iter()
                .find(|info| info.job_name == name)
                .ok_or_else(|| format!("missing scheduled job {name}"))?;
            assert!(
                scheduled.next_scheduled <= deadline,
                "{name} waited for cron {} instead of running now",
                scheduled.next_scheduled
            );
        }
        Ok(())
    }

    struct StubDaemonProvider {
        dir: std::path::PathBuf,
        interval: Duration,
        retry: u32,
        fail_run: bool,
    }

    #[async_trait::async_trait]
    impl crate::provider::MirrorProvider for StubDaemonProvider {
        fn name(&self) -> &str {
            "lsyncd-edge"
        }

        fn upstream(&self) -> &str {
            "rsync://upstream.invalid/edge/"
        }

        fn provider_type(&self) -> crate::provider::ProviderType {
            crate::provider::ProviderType::Lsyncd
        }

        fn interval(&self) -> Duration {
            self.interval
        }

        fn retry(&self) -> u32 {
            self.retry
        }

        fn timeout(&self) -> Duration {
            Duration::ZERO
        }

        fn working_dir(&self) -> &std::path::Path {
            &self.dir
        }

        fn log_dir(&self) -> &std::path::Path {
            &self.dir
        }

        fn log_file(&self) -> &std::path::Path {
            &self.dir
        }

        async fn run(
            &self,
            _ctx: crate::provider::RunContext,
        ) -> Result<(), crate::provider::ProviderError> {
            if self.fail_run {
                Err(crate::provider::ProviderError::Execution {
                    code: 1,
                    msg: "lsyncd crashed".into(),
                })
            } else {
                Ok(())
            }
        }

        async fn terminate(&self) -> Result<(), crate::provider::ProviderError> {
            Ok(())
        }

        async fn data_size(&self) -> Option<String> {
            None
        }

        fn is_master(&self) -> bool {
            false
        }

        fn daemon(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn resident_job_requeues_by_interval_ignoring_cron_after_exhausting_retries()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let sem = Arc::new(tokio::sync::Semaphore::new(1));
        for (expr, fail_run) in [("0 0 1 1 *", false), ("0 0 31 2 *", true)] {
            let (manager_tx, mut manager_rx) = mpsc::channel(16);
            let interval = Duration::from_secs(120);
            let provider: Box<dyn crate::provider::MirrorProvider> = Box::new(StubDaemonProvider {
                dir: tmp.path().to_path_buf(),
                interval,
                retry: 2,
                fail_run,
            });
            let (mut job, actor) = crate::job::JobActor::new(
                "lsyncd-edge".into(),
                manager_tx,
                Arc::clone(&sem),
                provider,
                Vec::new(),
            );
            job.cron = Some(expr.parse()?);
            let actor_handle = tokio::spawn(actor.run());

            let jobs_handle = Arc::new(tokio::sync::RwLock::new(HashMap::from([(
                "lsyncd-edge".to_string(),
                job.clone(),
            )])));
            let schedule_queue = Arc::new(Mutex::new(crate::schedule::ScheduleQueue::new()));

            let before = chrono::Utc::now();
            job.send_ctrl(CtrlAction::Start).await?;
            let scheduled_msg = tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(msg) = manager_rx.recv().await {
                    if msg.schedule {
                        return Some(msg);
                    }
                }
                None
            })
            .await?
            .ok_or("resident job never emitted a scheduled message")?;
            assert_eq!(scheduled_msg.status, SyncStatus::Failed);

            super::requeue_if_needed(&scheduled_msg, &jobs_handle, &schedule_queue).await;
            let after = chrono::Utc::now();

            let queued = schedule_queue.lock().await.get_jobs();
            assert_eq!(queued.len(), 1, "cron={expr} failed to requeue");
            let delta = chrono::TimeDelta::from_std(interval)?;
            assert!(
                queued[0].next_scheduled >= before + delta
                    && queued[0].next_scheduled <= after + delta,
                "cron={expr} requeued at {} instead of interval {:?}",
                queued[0].next_scheduled,
                interval
            );

            job.send_ctrl(CtrlAction::Halt).await?;
            actor_handle.await?;
        }
        Ok(())
    }
}
