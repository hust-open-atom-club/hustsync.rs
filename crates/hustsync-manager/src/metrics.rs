//! Prometheus metrics: sync counters kept in memory, gauges rebuilt from the database per scrape.

use std::{
    collections::{HashMap, HashSet},
    error::Error,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use hustsync_internal::{
    msg::{MirrorStatus, WorkerStatus},
    status::SyncStatus,
};
use prometheus::{
    GaugeVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry, TEXT_FORMAT, TextEncoder,
    core::Collector,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::Manager;

type Res<T> = Result<T, Box<dyn Error + Send + Sync>>;

const MIRROR: [&str; 2] = ["mirror", "worker"];

/// Upper bound on `(mirror, worker)` label pairs tracked by the counters: an
/// unauthenticated client could otherwise grow the series without limit.
const MAX_SERIES: usize = 4096;
/// Workers probed in flight per scrape; the rest wait for a permit.
const PROBE_CONCURRENCY: usize = 8;
/// Resolved addresses tried per worker before giving up.
const MAX_PROBE_ADDRS: usize = 4;
/// Overall budget per worker probe; a scrape stays well inside the router's 10 s request timeout.
const PROBE_TIMEOUT: Duration = Duration::from_secs(6);

/// Counters and last completed durations that live as long as the manager.
pub struct Metrics {
    reg: Registry,
    syncs: IntCounterVec,
    last_durations: Mutex<HashMap<(String, String), f64>>,
    known: Mutex<HashSet<(String, String)>>,
    series_cap_warned: AtomicBool,
}

impl Metrics {
    pub fn new() -> prometheus::Result<Self> {
        let reg = Registry::new();
        let syncs = add(
            &reg,
            IntCounterVec::new(
                Opts::new("hustsync_syncs_total", "Finished sync attempts by result."),
                &["mirror", "worker", "result"],
            )?,
        )?;
        Ok(Self {
            reg,
            syncs,
            last_durations: Mutex::new(HashMap::new()),
            known: Mutex::new(HashSet::new()),
            series_cap_warned: AtomicBool::new(false),
        })
    }

    /// Counts a finished sync attempt using canonical path identifiers.
    pub fn record(&self, worker: &str, mirror: &str, s: &MirrorStatus) {
        if !matches!(s.status, SyncStatus::Success | SyncStatus::Failed) {
            return;
        }
        let key = (mirror.to_owned(), worker.to_owned());
        if let Ok(mut known) = self.known.lock()
            && !known.contains(&key)
        {
            if known.len() >= MAX_SERIES {
                drop(known);
                if !self.series_cap_warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        "metrics: reached the {MAX_SERIES} series cap for `hustsync_syncs_total`; \
                         new mirror/worker pairs are not counted until the manager restarts"
                    );
                }
                return;
            }
            known.insert(key);
        }
        self.syncs
            .with_label_values(&[mirror, worker, s.status.as_str()])
            .inc();
        if s.last_started.timestamp() > 0
            && let Ok(d) = (s.last_ended - s.last_started).to_std()
            && let Ok(mut guard) = self.last_durations.lock()
        {
            guard.insert((mirror.to_owned(), worker.to_owned()), d.as_secs_f64());
        }
    }
}

/// `GET /metrics` in the Prometheus text format.
pub async fn serve(State(mgr): State<Arc<Manager>>) -> Response {
    match encode(&mgr).await {
        Ok(body) => ([(header::CONTENT_TYPE, TEXT_FORMAT)], body).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn encode(mgr: &Manager) -> Res<String> {
    let mut all = mgr.metrics.reg.gather();
    all.extend(snapshot(mgr).await?.gather());
    Ok(TextEncoder::new().encode_to_string(&all)?)
}

/// Gauges describing mirrors and workers right now.
async fn snapshot(mgr: &Manager) -> Res<Registry> {
    let db = mgr.adapter.as_ref().ok_or("database not initialised")?;
    let workers = db.list_workers()?;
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
                "Current status per mirror as the `SyncStatus` index: none=0 failed=1 success=2 \
                 syncing=3 pre-syncing=4 paused=5 disabled=6.",
            ),
            &MIRROR,
        )?,
    )?;

    let took = add(
        &reg,
        GaugeVec::new(
            Opts::new(
                "hustsync_mirror_sync_duration_seconds",
                "Duration of the last finished sync.",
            ),
            &MIRROR,
        )?,
    )?;
    let fresh = add(
        &reg,
        IntGaugeVec::new(
            Opts::new(
                "hustsync_mirror_last_success_timestamp_seconds",
                "Unix time of the last successful sync.",
            ),
            &MIRROR,
        )?,
    )?;
    let cached_durations = mgr
        .metrics
        .last_durations
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();
    for m in &mirrors {
        let labels = [m.name.as_str(), &m.worker];
        by_status.with_label_values(&[m.status.as_str()]).inc();
        mirror_status
            .with_label_values(&[m.name.as_str(), &m.worker, m.status.as_str()])
            .set(1);
        mirror_state.with_label_values(&labels).set(i64::try_from(
            SyncStatus::ALL
                .iter()
                .position(|s| *s == m.status)
                .unwrap_or_default(),
        )?);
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
                .set(m.last_update.timestamp());
        }
    }

    let up = probe(mgr, &workers).await;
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

    Ok(reg)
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

fn add<C: Collector + Clone + 'static>(reg: &Registry, c: C) -> prometheus::Result<C> {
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
}
