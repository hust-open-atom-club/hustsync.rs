//! Metrics in groups: sync counters live in memory, the rest is read from the database when asked for.

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use hustsync_internal::{
    metrics::{
        self, Board, Families, Res,
        prometheus::{
            GaugeVec, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts,
            Registry, core::Collector, proto::MetricFamily,
        },
    },
    msg::{MirrorStatus, WorkerStatus},
    status::SyncStatus,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::Manager;

const MIRROR: [&str; 2] = ["mirror", "worker"];

/// Upper bound on tracked `(mirror, worker)` pairs and distinct histogram `worker` labels:
/// an unauthenticated client could otherwise grow retained series without limit.
const MAX_SERIES: usize = 4096;
/// Workers probed in flight per scrape; the rest wait for a permit.
const PROBE_CONCURRENCY: usize = 8;
/// Resolved addresses tried per worker before giving up.
const MAX_PROBE_ADDRS: usize = 4;
/// Overall budget per worker probe; a scrape stays well inside the router's 10 s request timeout.
const PROBE_TIMEOUT: Duration = Duration::from_secs(6);
/// Bucket bounds of `hustsync_sync_duration_seconds`, one second to one day.
const TOOK: [f64; 16] = [
    1.0, 5.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 1800.0, 3600.0, 7200.0, 14400.0,
    28800.0, 43200.0, 86400.0,
];

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Group {
    Mirrors,
    Workers,
    Syncs,
    Process,
}

impl metrics::Group for Group {
    const ALL: &'static [Self] = &[Self::Mirrors, Self::Workers, Self::Syncs, Self::Process];

    fn name(self) -> &'static str {
        match self {
            Self::Mirrors => "mirrors",
            Self::Workers => "workers",
            Self::Syncs => "syncs",
            Self::Process => "process",
        }
    }
}

/// Counters and last completed durations that live as long as the manager, plus group caches.
pub struct Metrics {
    board: Board<Group>,
    syncs: IntCounterVec,
    last_durations: Mutex<HashMap<(String, String), f64>>,
    known: Mutex<HashMap<(String, String), bool>>,
    took_workers: Mutex<HashSet<String>>,
    took_cap_warned: AtomicBool,
    series_cap_warned: AtomicBool,
    attempt_starts: Mutex<HashMap<(String, String), chrono::DateTime<chrono::Utc>>>,
    took: HistogramVec,
    #[cfg(feature = "push")]
    instance: Option<String>,
    #[cfg(feature = "push")]
    pub(crate) push: Vec<metrics::push::Target<Group>>,
}

impl Metrics {
    pub fn new(table: Option<&toml::Table>) -> Result<Self, String> {
        let cfg = table.map(metrics::MetricsConfig::parse).transpose()?;
        let cfg = cfg.as_ref();
        let bad = |e: metrics::prometheus::Error| e.to_string();
        #[cfg(not(feature = "push"))]
        if cfg.is_some_and(|c| !c.push.is_empty()) {
            return Err("[[metrics.push]]: built without a push feature".into());
        }
        Ok(Self {
            board: Board::new(cfg)?,
            syncs: IntCounterVec::new(
                Opts::new("hustsync_syncs_total", "Finished sync attempts by result."),
                &["mirror", "worker", "result"],
            )
            .map_err(bad)?,
            last_durations: Mutex::new(HashMap::new()),
            known: Mutex::new(HashMap::new()),
            took_workers: Mutex::new(HashSet::new()),
            took_cap_warned: AtomicBool::new(false),
            series_cap_warned: AtomicBool::new(false),
            attempt_starts: Mutex::new(HashMap::new()),
            took: HistogramVec::new(
                HistogramOpts::new(
                    "hustsync_sync_duration_seconds",
                    "Durations of finished syncs.",
                )
                .buckets(TOOK.to_vec()),
                &["worker", "result"],
            )
            .map_err(bad)?,
            #[cfg(feature = "push")]
            instance: cfg.and_then(|c| c.instance.clone()),
            #[cfg(feature = "push")]
            push: metrics::push::Target::all(cfg.map_or(&[][..], |c| &c.push))?,
        })
    }

    fn track_series(&self, key: &(String, String), mark_counted: bool) -> bool {
        let Ok(mut known) = self.known.lock() else {
            return false;
        };
        if let Some(counted) = known.get_mut(key) {
            *counted |= mark_counted;
            return true;
        }
        if known.len() < MAX_SERIES {
            known.insert(key.clone(), mark_counted);
            return true;
        }
        drop(known);
        if !self.series_cap_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "metrics: reached the {MAX_SERIES} series cap for `(mirror, worker)` pairs; \
                 new mirror/worker pairs are not tracked until uncounted slots are freed or the manager restarts"
            );
        }
        false
    }

    fn track_worker(&self, worker: &str) -> bool {
        let Ok(mut workers) = self.took_workers.lock() else {
            return false;
        };
        if workers.contains(worker) {
            return true;
        }
        if workers.len() < MAX_SERIES {
            workers.insert(worker.to_owned());
            return true;
        }
        drop(workers);
        if !self.took_cap_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "metrics: reached the {MAX_SERIES} worker cap for `hustsync_sync_duration_seconds`; \
                 new workers are not observed in the histogram until the manager restarts"
            );
        }
        false
    }

    /// Drops cached per-mirror tracking state for pairs no longer in storage, keeping pairs
    /// whose `hustsync_syncs_total` counter series remain in `self.syncs` charged to `MAX_SERIES`.
    pub fn retain_keys(&self, live: &HashSet<(&str, &str)>) {
        if let Ok(mut known) = self.known.lock() {
            known.retain(|(m, w), counted| *counted || live.contains(&(m.as_str(), w.as_str())));
        }
        if let Ok(mut starts) = self.attempt_starts.lock() {
            starts.retain(|(m, w), _| live.contains(&(m.as_str(), w.as_str())));
        }
        if let Ok(mut durations) = self.last_durations.lock() {
            durations.retain(|(m, w), _| live.contains(&(m.as_str(), w.as_str())));
        }
    }

    /// Drops cached per-mirror tracking state for `worker`, keeping pairs whose
    /// `hustsync_syncs_total` counter series remain in `self.syncs` charged to `MAX_SERIES`.
    pub fn prune_worker(&self, worker: &str) {
        if let Ok(mut known) = self.known.lock() {
            known.retain(|(_, w), counted| *counted || w != worker);
        }
        if let Ok(mut starts) = self.attempt_starts.lock() {
            starts.retain(|(_, w), _| w != worker);
        }
        if let Ok(mut durations) = self.last_durations.lock() {
            durations.retain(|(_, w), _| w != worker);
        }
    }

    /// Clears any in-flight attempt start time when a mirror is disabled or stopped.
    pub fn clear_attempt(&self, mirror: &str, worker: &str) {
        if let Ok(mut starts) = self.attempt_starts.lock() {
            starts.remove(&(mirror.to_owned(), worker.to_owned()));
        }
    }

    /// Counts a finished sync attempt using canonical path identifiers.
    pub fn record(&self, worker: &str, mirror: &str, s: &MirrorStatus) {
        let key = (mirror.to_owned(), worker.to_owned());
        if matches!(s.status, SyncStatus::PreSyncing | SyncStatus::Syncing) {
            if !self.track_series(&key, false) {
                return;
            }
            if let Ok(mut starts) = self.attempt_starts.lock() {
                starts.entry(key).or_insert_with(chrono::Utc::now);
            }
            return;
        }
        if !matches!(s.status, SyncStatus::Success | SyncStatus::Failed) {
            return;
        }
        let tracked = self.track_series(&key, true);
        let result = s.status.as_str();
        if tracked {
            self.syncs
                .with_label_values(&[mirror, worker, result])
                .inc();
        }
        let attempt_start = self
            .attempt_starts
            .lock()
            .ok()
            .and_then(|mut starts| starts.remove(&key))
            .unwrap_or(s.last_started);
        if attempt_start.timestamp() > 0
            && let Ok(d) = (s.last_ended - attempt_start).to_std()
            && self.track_worker(worker)
        {
            self.took
                .with_label_values(&[worker, result])
                .observe(d.as_secs_f64());
        }
        if tracked
            && s.last_started.timestamp() > 0
            && let Ok(d) = (s.last_ended - s.last_started).to_std()
            && let Ok(mut guard) = self.last_durations.lock()
        {
            guard.insert(key, d.as_secs_f64());
        }
    }
}

/// The group, from the cache when it is fresh.
pub async fn gather(mgr: &Manager, g: Group) -> Res<Families> {
    let m = &mgr.metrics;
    m.board
        .get(g, || async move {
            match g {
                Group::Mirrors => mirrors(mgr),
                Group::Workers => workers(mgr).await,
                Group::Syncs => Ok([m.syncs.collect(), m.took.collect()].concat()),
                Group::Process => metrics::process(),
            }
        })
        .await
}

#[cfg(feature = "push")]
fn default_manager_instance(addr: &str, port: u16) -> String {
    let wildcard = matches!(
        addr,
        "" | "0.0.0.0" | "::" | "127.0.0.1" | "::1" | "localhost"
    );
    if wildcard
        && let Some(host) = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::env::var("COMPUTERNAME").ok())
            .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
            .map(|h| h.trim().to_owned())
            .filter(|h| !h.is_empty())
    {
        return format!("{host}:{port}");
    }
    format!("{addr}:{port}")
}

/// Pushes to each `[[metrics.push]]` target until the manager stops.
#[cfg(feature = "push")]
pub fn push(mgr: &std::sync::Arc<Manager>) -> Vec<tokio::task::JoinHandle<()>> {
    let client = mgr.http_client.clone().unwrap_or_default();
    let instance = mgr.metrics.instance.clone().unwrap_or_else(|| {
        default_manager_instance(&mgr.config.server.addr, mgr.config.server.port)
    });
    let origin = metrics::push::Origin {
        service: "hustsync-manager",
        instance,
        start: std::time::SystemTime::now(),
    };
    let weak = std::sync::Arc::downgrade(mgr);
    metrics::push::spawn(mgr.metrics.push.clone(), &client, &origin, move |g| {
        let weak = std::sync::Weak::clone(&weak);
        async move {
            let mgr = weak.upgrade().ok_or("manager stopped")?;
            gather(&mgr, g).await
        }
    })
}

#[cfg(feature = "p8s")]
pub mod serve {
    //! `GET /metrics`, `/metrics/all` and `/metrics/<group>` in the p8s text format.

    use std::sync::Arc;

    use axum::{
        extract::{Path, State},
        http::{StatusCode, header},
        response::{IntoResponse, Response},
    };
    use hustsync_internal::metrics::{self, Families, Group as _, Res};

    use super::{Group, gather};
    use crate::Manager;

    pub async fn all(State(mgr): State<Arc<Manager>>) -> Response {
        reply(gather_all(&mgr).await)
    }

    pub async fn one(State(mgr): State<Arc<Manager>>, Path(name): Path<String>) -> Response {
        if name == "all" {
            return reply(gather_all(&mgr).await);
        }
        let Some(g) = Group::parse(&name) else {
            return (StatusCode::NOT_FOUND, metrics::unknown::<Group>(&name)).into_response();
        };
        reply(gather(&mgr, g).await.map(|f| vec![f]))
    }

    async fn gather_all(mgr: &Manager) -> Res<Vec<Families>> {
        let mut out = Vec::new();
        for &g in Group::ALL {
            out.push(gather(mgr, g).await?);
        }
        Ok(out)
    }

    fn reply(groups: Res<Vec<Families>>) -> Response {
        match groups.and_then(|g| metrics::text(&g)) {
            Ok(body) => ([(header::CONTENT_TYPE, metrics::TEXT)], body).into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    }
}

fn mirrors(mgr: &Manager) -> Res<Vec<MetricFamily>> {
    let db = mgr.adapter.as_ref().ok_or("database not initialised")?;
    let mirrors = db.list_all_mirror_status()?;
    let reg = Registry::new();

    let by_status = add(
        &reg,
        IntGaugeVec::new(
            Opts::new("hustsync_mirrors", "Mirrors by status."),
            &["status"],
        )?,
    )?;
    for s in SyncStatus::ALL {
        by_status.with_label_values(&[s.as_str()]).set(0);
    }
    let mirror_status = add(
        &reg,
        IntGaugeVec::new(
            Opts::new("hustsync_mirror_status", "Current status per mirror."),
            &["mirror", "worker", "status"],
        )?,
    )?;
    let mirror_state = add(
        &reg,
        IntGaugeVec::new(
            Opts::new(
                "hustsync_mirror_state",
                "Status: 0 none, 1 failed, 2 success, 3 syncing, 4 pre-syncing, 5 paused, 6 disabled.",
            ),
            &MIRROR,
        )?,
    )?;
    let info = add(
        &reg,
        IntGaugeVec::new(
            Opts::new("hustsync_mirror_info", "Upstream and role of each mirror."),
            &["mirror", "worker", "upstream", "role"],
        )?,
    )?;
    let size = gauge(&reg, "hustsync_mirror_size_bytes", "Size of the mirror.")?;
    let took = gauge(
        &reg,
        "hustsync_mirror_sync_duration_seconds",
        "Duration of the last finished sync.",
    )?;
    let fresh = gauge(
        &reg,
        "hustsync_mirror_last_success_timestamp_seconds",
        "Unix time of the last successful sync.",
    )?;
    let next = gauge(
        &reg,
        "hustsync_mirror_next_sync_timestamp_seconds",
        "Unix time of the next scheduled sync.",
    )?;
    let cached_durations = mgr
        .metrics
        .last_durations
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();
    let failures = gauge(
        &reg,
        "hustsync_mirror_failures",
        "Failed runs in a row since the manager started.",
    )?;

    for m in &mirrors {
        let labels = [m.name.as_str(), &m.worker];
        failures.with_label_values(&labels).set(0.0);
        by_status.with_label_values(&[m.status.as_str()]).inc();
        mirror_status
            .with_label_values(&[m.name.as_str(), &m.worker, m.status.as_str()])
            .set(1);
        let code = SyncStatus::ALL.iter().position(|s| *s == m.status);
        mirror_state
            .with_label_values(&labels)
            .set(i64::try_from(code.unwrap_or_default())?);
        let role = if m.is_master { "master" } else { "slave" };
        info.with_label_values(&[m.name.as_str(), &m.worker, &m.upstream, role])
            .set(1);
        if let Ok(b) = parse_size::parse_size(m.size.replace(',', "")) {
            size.with_label_values(&labels).set(b as f64);
        }
        let dur = cached_durations
            .get(&(m.name.clone(), m.worker.clone()))
            .copied()
            .or_else(|| {
                (m.last_started.timestamp() > 0)
                    .then(|| (m.last_ended - m.last_started).to_std().ok())
                    .flatten()
                    .map(|d| d.as_secs_f64())
            });
        if let Some(secs) = dur {
            took.with_label_values(&labels).set(secs);
        }
        if m.last_update.timestamp() > 0 {
            fresh
                .with_label_values(&labels)
                .set(m.last_update.timestamp() as f64);
        }
        if m.next_scheduled.timestamp() > 0
            && !matches!(
                m.status,
                SyncStatus::Syncing
                    | SyncStatus::PreSyncing
                    | SyncStatus::Paused
                    | SyncStatus::Disabled
            )
        {
            next.with_label_values(&labels)
                .set(m.next_scheduled.timestamp() as f64);
        }
    }
    let live: std::collections::HashSet<(&str, &str)> = mirrors
        .iter()
        .map(|m| (m.name.as_str(), m.worker.as_str()))
        .collect();
    for ((mirror, worker), n) in mgr.streaks.all() {
        if live.contains(&(mirror.as_str(), worker.as_str())) {
            failures
                .with_label_values(&[mirror.as_str(), &worker])
                .set(n.into());
        }
    }
    Ok(reg.gather())
}

async fn workers(mgr: &Manager) -> Res<Vec<MetricFamily>> {
    let db = mgr.adapter.as_ref().ok_or("database not initialised")?;
    let workers = db.list_workers()?;
    let up = probe(mgr, &workers).await;
    let reg = Registry::new();

    let worker_up = add(
        &reg,
        IntGaugeVec::new(
            Opts::new("hustsync_worker_up", "Whether the worker answers HTTP."),
            &["worker"],
        )?,
    )?;
    for (id, ok) in &up {
        worker_up
            .with_label_values(&[id.as_str()])
            .set(i64::from(*ok));
    }
    let seen = add(
        &reg,
        GaugeVec::new(
            Opts::new(
                "hustsync_worker_last_online_timestamp_seconds",
                "Unix time the worker last reached the manager.",
            ),
            &["worker"],
        )?,
    )?;
    for w in &workers {
        if w.last_online.timestamp() > 0 {
            seen.with_label_values(&[w.id.as_str()])
                .set(w.last_online.timestamp() as f64);
        }
    }
    add(
        &reg,
        IntGauge::new("hustsync_workers", "Registered workers.")?,
    )?
    .set(i64::try_from(workers.len())?);
    add(
        &reg,
        IntGauge::new("hustsync_workers_online", "Workers answering HTTP.")?,
    )?
    .set(i64::try_from(up.iter().filter(|(_, ok)| *ok).count())?);
    Ok(reg.gather())
}

fn parse_safe_worker_url(raw: &str) -> Option<(reqwest::Url, String, u16)> {
    let url = reqwest::Url::parse(raw).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        return None;
    }
    let host = url.host_str()?.to_owned();
    let port = url.port_or_known_default()?;
    Some((url, host, port))
}

fn is_allowed_worker_ip(ip: IpAddr, port: u16, mgr_addr: &str, mgr_port: u16) -> bool {
    let ip = match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    };
    if ip.is_unspecified() || ip.is_multicast() {
        return false;
    }
    match ip {
        IpAddr::V4(v4) if v4.is_broadcast() || v4.is_link_local() => return false,
        IpAddr::V6(v6) if (v6.segments()[0] & 0xffc0) == 0xfe80 => return false,
        _ => {}
    }
    if port == mgr_port {
        if ip.is_loopback() {
            return false;
        }
        if let Ok(mgr_ip) = mgr_addr.trim_matches(['[', ']']).parse::<IpAddr>()
            && (mgr_ip.is_unspecified() || mgr_ip == ip)
        {
            return false;
        }
    }
    true
}

async fn resolve_worker_target(
    raw: &str,
    mgr_addr: &str,
    mgr_port: u16,
) -> Option<(reqwest::Url, String, Vec<SocketAddr>)> {
    let (url, host, port) = parse_safe_worker_url(raw)?;
    let bare = host.trim_matches(['[', ']']);
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return is_allowed_worker_ip(ip, port, mgr_addr, mgr_port).then_some((
            url,
            host,
            vec![SocketAddr::new(ip, port)],
        ));
    }
    if port == mgr_port && bare.eq_ignore_ascii_case("localhost") {
        return None;
    }
    let addrs: Vec<SocketAddr> = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::lookup_host((bare, port)),
    )
    .await
    .ok()?
    .ok()?
    .collect();
    if addrs.is_empty()
        || addrs
            .iter()
            .any(|a| !is_allowed_worker_ip(a.ip(), port, mgr_addr, mgr_port))
    {
        return None;
    }
    // Every resolved address is returned: `localhost` often resolves to ::1
    // first, while a default worker binds 127.0.0.1 only, so pinning the first
    // address would report a healthy worker as down.
    Some((url, host, addrs))
}

fn load_ca_cert(ca_cert: &str) -> Option<reqwest::Certificate> {
    let path = ca_cert.trim();
    if path.is_empty() {
        return None;
    }
    let pem = std::fs::read(path).ok()?;
    reqwest::Certificate::from_pem(&pem).ok()
}

/// Contacts every worker; any HTTP response counts as online.
async fn probe(mgr: &Manager, workers: &[WorkerStatus]) -> Vec<(String, bool)> {
    if mgr.http_client.is_none() {
        return workers.iter().map(|w| (w.id.clone(), false)).collect();
    }
    let ca_cert = load_ca_cert(&mgr.config.files.ca_cert);
    let mgr_addr = mgr.config.server.addr.clone();
    let mgr_port = mgr.config.server.port;
    let permits = Arc::new(Semaphore::new(PROBE_CONCURRENCY));
    let mut set = JoinSet::new();
    for w in workers {
        let id = w.id.clone();
        let raw_url = w.url.clone();
        let mgr_addr = mgr_addr.clone();
        let ca_cert = ca_cert.clone();
        let permits = Arc::clone(&permits);
        set.spawn(async move {
            let Ok(_permit) = permits.acquire().await else {
                return (id, false);
            };
            let Some((url, host, addrs)) =
                resolve_worker_target(&raw_url, &mgr_addr, mgr_port).await
            else {
                return (id, false);
            };
            let answers = answers(url, &host, addrs, ca_cert.as_ref());
            match tokio::time::timeout(PROBE_TIMEOUT, answers).await {
                Ok(ok) => (id, ok),
                Err(_) => (id, false),
            }
        });
    }
    set.join_all().await
}

/// Tries the resolved addresses in order; any HTTP response counts as online.
async fn answers(
    url: reqwest::Url,
    host: &str,
    addrs: Vec<SocketAddr>,
    ca_cert: Option<&reqwest::Certificate>,
) -> bool {
    for addr in addrs.into_iter().take(MAX_PROBE_ADDRS) {
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .resolve(host, addr);
        if let Some(cert) = ca_cert {
            builder = builder.tls_certs_merge([cert.clone()]);
        }
        let Ok(client) = builder.build() else {
            continue;
        };
        if client.get(url.clone()).send().await.is_ok() {
            return true;
        }
    }
    false
}

fn gauge(reg: &Registry, name: &str, help: &str) -> Res<GaugeVec> {
    Ok(add(reg, GaugeVec::new(Opts::new(name, help), &MIRROR)?)?)
}

fn add<C: Collector + Clone + 'static>(reg: &Registry, c: C) -> metrics::prometheus::Result<C> {
    reg.register(Box::new(c.clone()))?;
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::resolve_worker_target;

    #[tokio::test]
    async fn worker_probe_rejects_link_local_self_and_non_root() {
        for bad in [
            "http://169.254.169.254/",
            "http://[::ffff:169.254.169.254]/",
            "http://[fe80::1]:8080/",
            "http://127.0.0.1:8080/latest/meta-data",
            "http://user:pass@127.0.0.1:8080/",
            "http://127.0.0.1:8080/?q=1",
            "http://127.0.0.1:3000/",
            "http://0.0.0.0:8080/",
        ] {
            assert!(
                resolve_worker_target(bad, "127.0.0.1", 3000)
                    .await
                    .is_none(),
                "{bad}"
            );
        }
        assert!(
            resolve_worker_target("http://127.0.0.1:8080/", "127.0.0.1", 3000)
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn worker_probe_falls_back_across_resolved_addresses()
    -> Result<(), Box<dyn std::error::Error>> {
        let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let dead_addr = dead.local_addr()?;
        drop(dead);

        let live = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let live_addr = live.local_addr()?;
        let srv = tokio::spawn(async move {
            let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
            let _ = axum::serve(live, app).await;
        });

        let url = reqwest::Url::parse(&format!("http://worker.invalid:{}/", live_addr.port()))?;
        let ok = super::answers(url, "worker.invalid", vec![dead_addr, live_addr], None).await;
        srv.abort();
        assert!(ok);
        Ok(())
    }

    #[test]
    fn series_cap_bounds_attempt_starts_keeps_histogram_and_preserves_presync_start()
    -> Result<(), Box<dyn std::error::Error>> {
        let m = super::Metrics::new(None)?;
        let now = chrono::Utc::now();
        let status = |st, started, ended| hustsync_internal::msg::MirrorStatus {
            name: "m".into(),
            worker: "w".into(),
            upstream: String::new(),
            size: String::new(),
            error_msg: String::new(),
            last_update: hustsync_internal::msg::ZERO_TIME,
            last_started: started,
            last_ended: ended,
            next_scheduled: hustsync_internal::msg::ZERO_TIME,
            status: st,
            is_master: true,
        };

        // PreSyncing timestamp is kept when Syncing arrives.
        m.record("w0", "m0", &status(super::SyncStatus::PreSyncing, now, now));
        let first = m
            .attempt_starts
            .lock()
            .ok()
            .and_then(|g| g.get(&("m0".into(), "w0".into())).copied())
            .ok_or("missing PreSyncing start")?;
        std::thread::sleep(std::time::Duration::from_millis(5));
        m.record("w0", "m0", &status(super::SyncStatus::Syncing, now, now));
        let second = m
            .attempt_starts
            .lock()
            .ok()
            .and_then(|g| g.get(&("m0".into(), "w0".into())).copied())
            .ok_or("missing Syncing start")?;
        assert_eq!(first, second);

        // Fill up to MAX_SERIES.
        for i in 1..super::MAX_SERIES {
            let name = format!("m{i}");
            m.record(
                "w0",
                &name,
                &status(super::SyncStatus::PreSyncing, now, now),
            );
        }
        // Beyond the cap, attempt_starts must stay bounded at MAX_SERIES.
        m.record(
            "w0",
            "overflow",
            &status(super::SyncStatus::PreSyncing, now, now),
        );
        assert_eq!(
            m.attempt_starts.lock().ok().map(|g| g.len()),
            Some(super::MAX_SERIES)
        );
        // Histogram still records overflow attempt duration.
        let before = m
            .took
            .with_label_values(&["w0", "success"])
            .get_sample_count();
        m.record(
            "w0",
            "overflow",
            &status(
                super::SyncStatus::Success,
                now - chrono::TimeDelta::seconds(2),
                now,
            ),
        );
        let after = m
            .took
            .with_label_values(&["w0", "success"])
            .get_sample_count();
        assert_eq!(after, before + 1);

        // retain_keys prunes uncounted known entries, attempt_starts, and last_durations together.
        let mut live = std::collections::HashSet::new();
        live.insert(("m0", "w0"));
        m.retain_keys(&live);
        assert_eq!(m.known.lock().ok().map(|g| g.len()), Some(1));
        assert_eq!(m.attempt_starts.lock().ok().map(|g| g.len()), Some(1));
        Ok(())
    }

    #[test]
    fn retained_counter_pairs_stay_charged_to_series_cap_across_prunes()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::Collector;

        let m = super::Metrics::new(None)?;
        let now = chrono::Utc::now();
        let finished = hustsync_internal::msg::MirrorStatus {
            name: "m".into(),
            worker: "w".into(),
            upstream: String::new(),
            size: String::new(),
            error_msg: String::new(),
            last_update: now,
            last_started: now - chrono::TimeDelta::seconds(1),
            last_ended: now,
            next_scheduled: hustsync_internal::msg::ZERO_TIME,
            status: super::SyncStatus::Success,
            is_master: true,
        };
        let empty = std::collections::HashSet::new();

        for i in 0..(super::MAX_SERIES + 64) {
            let name = format!("m{i}");
            m.record("w0", &name, &finished);
            m.retain_keys(&empty);
        }

        assert_eq!(m.attempt_starts.lock().ok().map(|g| g.len()), Some(0));
        assert_eq!(m.last_durations.lock().ok().map(|g| g.len()), Some(0));
        assert_eq!(
            m.known.lock().ok().map(|g| g.len()),
            Some(super::MAX_SERIES)
        );
        let fams = m.syncs.collect();
        assert_eq!(
            fams.first().map(|f| f.get_metric().len()),
            Some(super::MAX_SERIES)
        );
        Ok(())
    }

    #[test]
    fn histogram_worker_cap_bounds_distinct_workers_and_keeps_admitted_workers()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::Collector;

        let m = super::Metrics::new(None)?;
        let now = chrono::Utc::now();
        let make = |status, started, ended| hustsync_internal::msg::MirrorStatus {
            name: "m0".into(),
            worker: "w".into(),
            upstream: String::new(),
            size: String::new(),
            error_msg: String::new(),
            last_update: ended,
            last_started: started,
            last_ended: ended,
            next_scheduled: hustsync_internal::msg::ZERO_TIME,
            status,
            is_master: true,
        };
        let pre = make(super::SyncStatus::PreSyncing, now, now);
        let finished = make(
            super::SyncStatus::Success,
            now - chrono::TimeDelta::seconds(1),
            now + chrono::TimeDelta::seconds(10),
        );
        let empty = std::collections::HashSet::new();

        for i in 0..(super::MAX_SERIES + 64) {
            let worker = format!("w{i}");
            m.record(&worker, "m0", &pre);
            m.record(&worker, "m0", &finished);
            m.retain_keys(&empty);
        }

        let fams = m.took.collect();
        assert_eq!(
            fams.first().map(|f| f.get_metric().len()),
            Some(super::MAX_SERIES)
        );
        assert_eq!(
            m.took_workers.lock().ok().map(|g| g.len()),
            Some(super::MAX_SERIES)
        );

        // Already-admitted worker still records histogram observations even after both caps fill.
        m.record("w0", "m-extra", &pre);
        m.record("w0", "m-extra", &finished);
        assert_eq!(
            m.took
                .with_label_values(&["w0", "success"])
                .get_sample_count(),
            2
        );
        Ok(())
    }
}
