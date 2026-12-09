//! `GET /metrics` and `/metrics/<group>`: sync counters, mirror gauges, live worker probes, caching and pushes.

#![cfg(feature = "p8s")]

mod contract;

use std::{collections::BTreeSet, sync::Arc};

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
    routing::get,
};
use hustsync_manager::Manager;
use serde_json::{Value, json};
use tower::ServiceExt;

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn post(app: &Router, uri: &str, body: Value) -> Res<StatusCode> {
    let req = Request::post(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))?;
    Ok(app.clone().oneshot(req).await?.status())
}

async fn register(app: &Router, id: &str, url: &str) -> Res {
    let w = json!({
        "id": id, "url": url, "token": "",
        "last_online": "1970-01-01T00:00:00Z", "last_register": "1970-01-01T00:00:00Z"
    });
    assert_eq!(post(app, "/workers", w).await?, StatusCode::OK);
    Ok(())
}

async fn report_sized(app: &Router, worker: &str, mirror: &str, status: &str, size: &str) -> Res {
    let zero = "1970-01-01T00:00:00Z";
    let s = json!({
        "name": mirror, "worker": worker, "upstream": "rsync://up/m/", "size": size, "error_msg": "",
        "last_update": zero, "last_started": zero, "last_ended": zero,
        "next_schedule": "2030-01-01T00:00:00Z", "status": status, "is_master": true
    });
    let uri = format!("/workers/{worker}/jobs/{mirror}");
    assert_eq!(post(app, &uri, s).await?, StatusCode::OK);
    Ok(())
}

async fn report(app: &Router, worker: &str, mirror: &str, status: &str) -> Res {
    report_sized(app, worker, mirror, status, "").await
}

async fn get_text(app: &Router, uri: &str) -> Res<(StatusCode, String)> {
    let resp = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty())?)
        .await?;
    let status = resp.status();
    Ok((status, String::from_utf8(contract::body_bytes(resp).await)?))
}

async fn scrape(app: &Router, uri: &str) -> Res<String> {
    let (status, text) = get_text(app, uri).await?;
    assert_eq!(status, StatusCode::OK, "{uri}: {text}");
    Ok(text)
}

fn families(text: &str) -> BTreeSet<String> {
    text.lines()
        .filter_map(|l| l.strip_prefix("# TYPE ")?.split(' ').next())
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn metrics_cover_syncs_mirrors_and_workers() -> Res {
    let (app, _dir) = contract::spawn_manager();
    let live = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/", live.local_addr()?);
    tokio::spawn(axum::serve(live, Router::new().route("/", get(|| async { "ok" }))).into_future());

    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let dead_url = format!("http://{}/", dead.local_addr()?);
    tokio::spawn(async move {
        while let Ok((stream, _)) = dead.accept().await {
            drop(stream);
        }
    });

    register(&app, "w1", &url).await?;
    register(&app, "w2", &dead_url).await?;
    for (mirror, status, size) in [
        ("m1", "pre-syncing", ""),
        ("m1", "success", "1.5G"),
        ("m2", "failed", "unknown"),
        ("m2", "failed", "unknown"),
    ] {
        report_sized(&app, "w1", mirror, status, size).await?;
    }

    let text = scrape(&app, "/metrics").await?;
    for line in [
        r#"hustsync_syncs_total{mirror="m1",result="success",worker="w1"} 1"#,
        r#"hustsync_syncs_total{mirror="m2",result="failed",worker="w1"} 2"#,
        r#"hustsync_sync_duration_seconds_count{result="success",worker="w1"} 1"#,
        r#"hustsync_mirrors{status="success"} 1"#,
        r#"hustsync_mirrors{status="failed"} 1"#,
        r#"hustsync_mirrors{status="syncing"} 0"#,
        r#"hustsync_mirror_status{mirror="m1",status="success",worker="w1"} 1"#,
        r#"hustsync_mirror_status{mirror="m2",status="failed",worker="w1"} 1"#,
        r#"hustsync_mirror_state{mirror="m1",worker="w1"} 2"#,
        r#"hustsync_mirror_state{mirror="m2",worker="w1"} 1"#,
        r#"hustsync_mirror_failures{mirror="m1",worker="w1"} 0"#,
        r#"hustsync_mirror_failures{mirror="m2",worker="w1"} 1"#,
        r#"hustsync_mirror_info{mirror="m1",role="master",upstream="rsync://up/m/",worker="w1"} 1"#,
        r#"hustsync_mirror_size_bytes{mirror="m1",worker="w1"} 1500000000"#,
        r#"hustsync_mirror_next_sync_timestamp_seconds{mirror="m1",worker="w1"} 1893456000"#,
        "hustsync_workers 2",
        "hustsync_workers_online 1",
        r#"hustsync_worker_up{worker="w1"} 1"#,
        r#"hustsync_worker_up{worker="w2"} 0"#,
    ] {
        assert!(
            text.lines().any(|l| l == line),
            "missing `{line}` in\n{text}"
        );
    }
    for prefix in [
        r#"hustsync_mirror_sync_duration_seconds{mirror="m1",worker="w1"} "#,
        r#"hustsync_mirror_last_success_timestamp_seconds{mirror="m1",worker="w1"} "#,
        r#"hustsync_worker_last_online_timestamp_seconds{worker="w1"} "#,
    ] {
        assert!(
            text.lines().any(|l| l.starts_with(prefix)),
            "missing `{prefix}` in\n{text}"
        );
    }
    assert!(!text.contains(r#"hustsync_mirror_last_success_timestamp_seconds{mirror="m2""#));
    assert!(!text.contains(r#"hustsync_mirror_size_bytes{mirror="m2""#));

    // Starting a new run preserves the last completed duration.
    report_sized(&app, "w1", "m1", "pre-syncing", "").await?;
    let during_sync = scrape(&app, "/metrics").await?;
    assert!(
        during_sync
            .lines()
            .any(|l| l
                .starts_with(r#"hustsync_mirror_sync_duration_seconds{mirror="m1",worker="w1"} "#)),
        "duration disappeared during active sync:\n{during_sync}"
    );
    assert!(
        !during_sync.contains(r#"hustsync_mirror_next_sync_timestamp_seconds{mirror="m1""#),
        "stale next_sync exported while pre-syncing:\n{during_sync}"
    );
    Ok(())
}

#[tokio::test]
async fn next_sync_metric_omits_unscheduled_mirror_states() -> Res {
    let (app, _dir) = contract::spawn_manager();
    report(&app, "w1", "sched", "success").await?;
    for (mirror, status) in [
        ("m-syncing", "syncing"),
        ("m-presync", "pre-syncing"),
        ("m-paused", "paused"),
        ("m-disabled", "disabled"),
    ] {
        report(&app, "w1", mirror, status).await?;
    }

    let text = scrape(&app, "/metrics/mirrors").await?;
    assert!(
        text.contains(
            r#"hustsync_mirror_next_sync_timestamp_seconds{mirror="sched",worker="w1"} 1893456000"#
        ),
        "scheduled mirror missing next_sync:\n{text}"
    );
    for mirror in ["m-syncing", "m-presync", "m-paused", "m-disabled"] {
        let needle = format!(r#"hustsync_mirror_next_sync_timestamp_seconds{{mirror="{mirror}""#);
        assert!(
            !text.contains(&needle),
            "unscheduled mirror `{mirror}` exported stale next_sync:\n{text}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn retrying_failed_attempt_counts_in_metrics_without_advancing_streak() -> Res {
    let (mgr, _dir) = contract::manager_with(None);
    let app = Arc::clone(&mgr).make_router();

    let status_payload = |status: &str| {
        json!({
            "name": "m1", "worker": "w1", "upstream": "rsync://up/m/", "size": "", "error_msg": "retry",
            "last_update": "1970-01-01T00:00:00Z", "last_started": "1970-01-01T00:00:00Z",
            "last_ended": "1970-01-01T00:00:00Z", "next_schedule": "1970-01-01T00:00:00Z",
            "status": status, "is_master": true
        })
    };

    for (status, retrying) in [("pre-syncing", false), ("syncing", false), ("failed", true)] {
        let mut req =
            Request::post("/workers/w1/jobs/m1").header(header::CONTENT_TYPE, "application/json");
        if retrying {
            req = req.header("x-hustsync-retrying", "1");
        }
        let resp = app
            .clone()
            .oneshot(req.body(Body::from(status_payload(status).to_string()))?)
            .await?;
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert!(
        mgr.streaks.all().iter().all(|(_, n)| *n == 0),
        "retrying failure advanced streak: {:?}",
        mgr.streaks.all()
    );

    let final_req = Request::post("/workers/w1/jobs/m1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(status_payload("failed").to_string()))?;
    assert_eq!(
        app.clone().oneshot(final_req).await?.status(),
        StatusCode::OK
    );
    assert_eq!(
        mgr.streaks.all(),
        vec![(("m1".to_string(), "w1".to_string()), 1)]
    );

    let syncs = scrape(&app, "/metrics/syncs").await?;
    assert!(
        syncs
            .lines()
            .any(|l| l == r#"hustsync_syncs_total{mirror="m1",result="failed",worker="w1"} 2"#),
        "retrying failed attempt dropped from counter:\n{syncs}"
    );
    Ok(())
}

#[tokio::test]
async fn groups_split_the_whole_without_overlap() -> Res {
    let (app, _dir) = contract::spawn_manager();
    report(&app, "w1", "m1", "success").await?;
    let all = families(&scrape(&app, "/metrics").await?);
    assert_eq!(all, families(&scrape(&app, "/metrics/all").await?));
    let mut union = BTreeSet::new();
    for g in ["mirrors", "workers", "syncs", "process"] {
        let fams = families(&scrape(&app, &format!("/metrics/{g}")).await?);
        assert!(!fams.is_empty(), "{g} is empty");
        assert!(union.is_disjoint(&fams), "{g} overlaps: {fams:?}");
        union.extend(fams);
    }
    assert_eq!(union, all);
    Ok(())
}

#[tokio::test]
async fn unknown_groups_are_404_with_the_list() -> Res {
    let (app, _dir) = contract::spawn_manager();
    let (status, body) = get_text(&app, "/metrics/nope").await?;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body,
        "unknown metric group `nope`; groups are mirrors, workers, syncs, process"
    );
    Ok(())
}

#[tokio::test]
async fn cached_groups_stay_until_they_expire() -> Res {
    let cfg: toml::Table = toml::from_str("cache = { mirrors = 3600 }")?;
    let (mgr, _dir) = contract::manager_with(Some(cfg));
    let app = mgr.make_router();
    report(&app, "w1", "m1", "success").await?;
    let before = scrape(&app, "/metrics/mirrors").await?;
    report(&app, "w1", "m2", "failed").await?;
    assert_eq!(scrape(&app, "/metrics/mirrors").await?, before);
    let syncs = scrape(&app, "/metrics/syncs").await?;
    let m2 = r#"hustsync_syncs_total{mirror="m2",result="failed",worker="w1"} 1"#;
    assert!(syncs.lines().any(|l| l == m2), "{syncs}");
    Ok(())
}

#[test]
fn unknown_cache_groups_stop_the_manager() -> Res {
    let cfg: toml::Table = toml::from_str("cache = { mirror = 10 }")?;
    let dir = tempfile::TempDir::new()?;
    let err = Manager::new(contract::config(&dir.path().join("t.db"), Some(cfg)))
        .err()
        .ok_or("an unknown group must stop the manager")?;
    assert!(
        err.to_string().contains("unknown metric group `mirror`"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn persisted_mirrors_export_zero_failure_streaks_before_live_events() -> Res {
    let (mgr, _dir) = contract::manager_with(None);
    let adapter = mgr.adapter.as_ref().ok_or("missing adapter")?;
    let persisted = hustsync_internal::msg::MirrorStatus {
        name: "persisted".into(),
        worker: "w1".into(),
        upstream: "rsync://up/persisted/".into(),
        size: String::new(),
        error_msg: String::new(),
        last_update: hustsync_internal::msg::ZERO_TIME,
        last_started: hustsync_internal::msg::ZERO_TIME,
        last_ended: hustsync_internal::msg::ZERO_TIME,
        next_scheduled: hustsync_internal::msg::ZERO_TIME,
        status: hustsync_internal::status::SyncStatus::Paused,
        is_master: true,
    };
    adapter.update_mirror_status("w1", "persisted", persisted)?;

    let app = Arc::clone(&mgr).make_router();
    let text = scrape(&app, "/metrics/mirrors").await?;
    assert!(
        text.lines()
            .any(|l| l == r#"hustsync_mirror_failures{mirror="persisted",worker="w1"} 0"#),
        "persisted mirror missing zero failure streak:\n{text}"
    );
    Ok(())
}

#[tokio::test]
async fn flush_disabled_jobs_drops_flushed_mirror_failure_streaks() -> Res {
    let (mgr, _dir) = contract::manager_with(None);
    let app = Arc::clone(&mgr).make_router();
    report(&app, "w1", "m-dead", "failed").await?;
    report(&app, "w1", "m-dead", "disabled").await?;
    assert!(
        scrape(&app, "/metrics/mirrors")
            .await?
            .contains(r#"hustsync_mirror_failures{mirror="m-dead",worker="w1"} 1"#)
    );

    let resp = app
        .clone()
        .oneshot(Request::delete("/jobs/disabled").body(Body::empty())?)
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(mgr.streaks.all().is_empty());

    let after = scrape(&app, "/metrics/mirrors").await?;
    assert!(
        !after.contains(r#"hustsync_mirror_failures{mirror="m-dead""#),
        "flushed mirror retained failure streak:\n{after}"
    );
    Ok(())
}

#[cfg(feature = "influx")]
#[tokio::test]
async fn pushes_reach_the_target_as_line_protocol() -> Res {
    use std::time::Duration;

    use axum::{http::HeaderMap, routing::post as on_post};
    use tokio::sync::mpsc;

    let (tx, mut rx) = mpsc::channel::<(Option<String>, String)>(4);
    let sink = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/telegraf", sink.local_addr()?);
    let recv = Router::new().route(
        "/telegraf",
        on_post(move |headers: HeaderMap, body: String| {
            let tx = tx.clone();
            async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let _ = tx.send((auth, body)).await;
                StatusCode::NO_CONTENT
            }
        }),
    );
    tokio::spawn(axum::serve(sink, recv).into_future());

    let push = format!(
        "instance = \"mgr-test\"\n[[push]]\nurl = \"{url}\"\ninterval = 1\ngroups = [\"mirrors\", \"syncs\"]\nheaders = {{ Authorization = \"Token t\" }}\n"
    );
    let cfg: toml::Table = toml::from_str(&push)?;
    let (mgr, _dir) = contract::manager_with(Some(cfg));
    let app = Arc::clone(&mgr).make_router();
    report(&app, "w1", "m1", "success").await?;
    let run = tokio::spawn(Arc::clone(&mgr).run(std::future::pending()));

    let (auth, body) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await?
        .ok_or("push channel closed")?;
    run.abort();
    assert_eq!(auth.as_deref(), Some("Token t"));
    let lines: Vec<_> = body
        .lines()
        .filter_map(|l| l.rsplit_once(' ').map(|(head, _)| head))
        .collect();
    for want in [
        "prometheus,instance=mgr-test,service=hustsync-manager,status=success hustsync_mirrors=1",
        "prometheus,instance=mgr-test,mirror=m1,service=hustsync-manager,worker=w1 hustsync_mirror_state=2",
        "prometheus,instance=mgr-test,mirror=m1,result=success,service=hustsync-manager,worker=w1 hustsync_syncs_total=1",
    ] {
        assert!(lines.contains(&want), "missing `{want}` in\n{body}");
    }
    assert!(
        !body.contains("hustsync_workers"),
        "workers were not asked for:\n{body}"
    );
    Ok(())
}

#[cfg(feature = "otlp")]
#[tokio::test]
async fn pushes_reach_the_target_as_otlp_protobuf() -> Res {
    use std::{sync::Arc, time::Duration};

    use axum::{body::Bytes, http::HeaderMap, routing::post as on_post};
    use tokio::sync::mpsc;

    let (tx, mut rx) = mpsc::channel::<(Option<String>, Bytes)>(4);
    let sink = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/v1/metrics", sink.local_addr()?);
    let recv = Router::new().route(
        "/v1/metrics",
        on_post(move |headers: HeaderMap, body: Bytes| {
            let tx = tx.clone();
            async move {
                let ct = headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let _ = tx.send((ct, body)).await;
                StatusCode::OK
            }
        }),
    );
    tokio::spawn(axum::serve(sink, recv).into_future());

    let push = format!(
        "instance = \"mgr-otlp\"\n[[push]]\nurl = \"{url}\"\nformat = \"otlp\"\ninterval = 1\ngroups = [\"syncs\"]\n"
    );
    let cfg: toml::Table = toml::from_str(&push)?;
    let (mgr, _dir) = contract::manager_with(Some(cfg));
    let app = Arc::clone(&mgr).make_router();
    report(&app, "w1", "m1", "success").await?;
    let run = tokio::spawn(Arc::clone(&mgr).run(std::future::pending()));

    let (ct, body) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await?
        .ok_or("push channel closed")?;
    run.abort();
    assert_eq!(ct.as_deref(), Some("application/x-protobuf"));
    assert!(!body.is_empty());
    Ok(())
}

#[tokio::test]
async fn status_report_with_zero_next_scheduled_preserves_schedule() -> Res {
    let (app, _dir) = contract::spawn_manager();
    report(&app, "w1", "m1", "success").await?;
    let next = "2030-01-02T03:04:05Z";
    let sched = serde_json::json!({
        "schedules": [{ "name": "m1", "next_schedule": next }]
    });
    let resp = app
        .clone()
        .oneshot(
            Request::post("/workers/w1/schedules")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(sched.to_string()))?,
        )
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);

    // Worker status reports send ZERO_TIME (year 1) for next_schedule.
    // Use "failed" because next_sync is intentionally omitted while syncing/paused/disabled.
    let zero = "1970-01-01T00:00:00Z";
    let payload = json!({
        "name": "m1", "worker": "w1", "upstream": "rsync://up/m/", "size": "", "error_msg": "",
        "last_update": zero, "last_started": zero, "last_ended": zero,
        "next_schedule": "0001-01-01T00:00:00Z", "status": "failed", "is_master": true
    });
    assert_eq!(
        post(&app, "/workers/w1/jobs/m1", payload).await?,
        StatusCode::OK
    );

    let mirrors = scrape(&app, "/metrics/mirrors").await?;
    let expected_ts = chrono::DateTime::parse_from_rfc3339(next)?.timestamp();
    let expected_line = format!(
        "hustsync_mirror_next_sync_timestamp_seconds{{mirror=\"m1\",worker=\"w1\"}} {expected_ts}"
    );
    assert!(
        mirrors.lines().any(|l| l == expected_line),
        "next_sync metric disappeared or changed after status report:\n{mirrors}"
    );
    Ok(())
}

#[derive(Default)]
struct MemDb {
    workers: std::sync::Mutex<std::collections::HashMap<String, Vec<u8>>>,
    jobs: std::sync::Mutex<std::collections::HashMap<(String, String), Vec<u8>>>,
}

impl hustsync_manager::database::DbAdapterTrait for MemDb {
    fn init(&self) -> Result<(), hustsync_manager::database::AdapterError> {
        Ok(())
    }

    fn list_workers(
        &self,
    ) -> Result<Vec<hustsync_internal::msg::WorkerStatus>, hustsync_manager::database::AdapterError>
    {
        self.workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|v| Ok(serde_json::from_slice(v)?))
            .collect()
    }

    fn get_worker(
        &self,
        worker_id: &str,
    ) -> Result<hustsync_internal::msg::WorkerStatus, hustsync_manager::database::AdapterError>
    {
        let bytes = self
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(worker_id)
            .cloned()
            .ok_or_else(|| {
                hustsync_manager::database::AdapterError::NotFound(worker_id.to_owned())
            })?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn delete_worker(
        &self,
        worker_id: &str,
    ) -> Result<(), hustsync_manager::database::AdapterError> {
        let removed = self
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(worker_id)
            .is_some();
        if removed {
            Ok(())
        } else {
            Err(hustsync_manager::database::AdapterError::NotFound(
                worker_id.to_owned(),
            ))
        }
    }

    fn create_worker(
        &self,
        w: hustsync_internal::msg::WorkerStatus,
    ) -> Result<hustsync_internal::msg::WorkerStatus, hustsync_manager::database::AdapterError>
    {
        let bytes = serde_json::to_vec(&w)?;
        self.workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(w.id.clone(), bytes);
        Ok(w)
    }

    fn refresh_worker(
        &self,
        worker_id: &str,
    ) -> Result<hustsync_internal::msg::WorkerStatus, hustsync_manager::database::AdapterError>
    {
        let mut w = self.get_worker(worker_id)?;
        w.last_online = chrono::Utc::now();
        self.create_worker(w)
    }

    fn update_mirror_status(
        &self,
        worker_id: &str,
        mirror_id: &str,
        status: hustsync_internal::msg::MirrorStatus,
    ) -> Result<hustsync_internal::msg::MirrorStatus, hustsync_manager::database::AdapterError>
    {
        let bytes = serde_json::to_vec(&status)?;
        self.jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((worker_id.to_owned(), mirror_id.to_owned()), bytes);
        Ok(status)
    }

    fn get_mirror_status(
        &self,
        worker_id: &str,
        mirror_id: &str,
    ) -> Result<hustsync_internal::msg::MirrorStatus, hustsync_manager::database::AdapterError>
    {
        let bytes = self
            .jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(worker_id.to_owned(), mirror_id.to_owned()))
            .cloned()
            .ok_or_else(|| {
                hustsync_manager::database::AdapterError::NotFound(format!(
                    "{mirror_id}/{worker_id}"
                ))
            })?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    fn list_mirror_status(
        &self,
        worker_id: &str,
    ) -> Result<Vec<hustsync_internal::msg::MirrorStatus>, hustsync_manager::database::AdapterError>
    {
        self.jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|((w, _), _)| w == worker_id)
            .map(|(_, v)| Ok(serde_json::from_slice(v)?))
            .collect()
    }

    fn list_all_mirror_status(
        &self,
    ) -> Result<Vec<hustsync_internal::msg::MirrorStatus>, hustsync_manager::database::AdapterError>
    {
        self.jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|v| Ok(serde_json::from_slice(v)?))
            .collect()
    }

    fn flush_disabled_jobs(&self) -> Result<(), hustsync_manager::database::AdapterError> {
        let mut jobs = self
            .jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut err = None;
        jobs.retain(|_, v| {
            match serde_json::from_slice::<hustsync_internal::msg::MirrorStatus>(v) {
                Ok(m) => {
                    m.status != hustsync_internal::status::SyncStatus::Disabled
                        && !m.name.is_empty()
                }
                Err(e) => {
                    err = Some(e);
                    true
                }
            }
        });
        drop(jobs);
        if let Some(e) = err {
            return Err(e.into());
        }
        Ok(())
    }

    fn close(&self) -> Result<(), hustsync_manager::database::AdapterError> {
        Ok(())
    }
}

#[tokio::test]
async fn flush_disabled_jobs_keeps_retained_counters_charged_to_series_cap() -> Res {
    let mut mgr = Manager::new(contract::config(std::path::Path::new(""), None))?;
    mgr.adapter = Some(Arc::new(MemDb::default()));
    let app = Arc::new(mgr).make_router();

    let flush = |app: &Router| {
        let app = app.clone();
        async move {
            let resp = app
                .oneshot(Request::delete("/jobs/disabled").body(Body::empty())?)
                .await?;
            assert_eq!(resp.status(), StatusCode::OK);
            Res::Ok(())
        }
    };

    // Uncounted pairs (`pre-syncing` only) free their admission slots when flushed.
    for i in 0..16 {
        let name = format!("u{i}");
        report(&app, "w1", &name, "pre-syncing").await?;
        report(&app, "w1", &name, "disabled").await?;
    }
    flush(&app).await?;

    // Counted pairs keep their `hustsync_syncs_total` series until restart and stay charged to
    // the 4096 series cap across `DELETE /jobs/disabled` flushes.
    for i in 0..4112 {
        let name = format!("m{i}");
        report(&app, "w1", &name, "success").await?;
        report(&app, "w1", &name, "disabled").await?;
        if (i + 1) % 512 == 0 {
            flush(&app).await?;
        }
    }
    flush(&app).await?;

    assert_eq!(scrape(&app, "/jobs").await?.trim(), "[]");
    let syncs = scrape(&app, "/metrics/syncs").await?;
    let total_series = syncs
        .lines()
        .filter(|l| l.starts_with("hustsync_syncs_total{"))
        .count();
    assert_eq!(total_series, 4096);
    assert!(
        syncs
            .lines()
            .any(|l| l == r#"hustsync_syncs_total{mirror="m4095",result="success",worker="w1"} 1"#),
        "expected last admitted counter series `m4095` to remain exported"
    );
    assert!(
        !syncs.contains(r#"mirror="m4096""#),
        "overflow pair `m4096` was admitted after flushing retired counter series"
    );
    Ok(())
}

#[tokio::test]
async fn worker_churn_caps_histogram_series_while_continuing_admitted_workers() -> Res {
    let mut mgr = Manager::new(contract::config(std::path::Path::new(""), None))?;
    mgr.adapter = Some(Arc::new(MemDb::default()));
    let app = Arc::new(mgr).make_router();

    let delete_ok = |app: &Router, uri: String| {
        let app = app.clone();
        async move {
            let resp = app
                .oneshot(Request::delete(uri).body(Body::empty())?)
                .await?;
            assert_eq!(resp.status(), StatusCode::OK);
            Res::Ok(())
        }
    };

    for i in 0..4112 {
        let worker = format!("w{i}");
        register(&app, &worker, "http://127.0.0.1:9/").await?;
        report(&app, &worker, "m0", "pre-syncing").await?;
        report(&app, &worker, "m0", "success").await?;
        report(&app, &worker, "m0", "disabled").await?;
        delete_ok(&app, format!("/workers/{worker}")).await?;
        if (i + 1) % 16 == 0 {
            delete_ok(&app, "/jobs/disabled".into()).await?;
        }
    }
    delete_ok(&app, "/jobs/disabled".into()).await?;

    // Already-admitted `w0` still records histogram observations even after both caps fill.
    report(&app, "w0", "m-extra", "pre-syncing").await?;
    report(&app, "w0", "m-extra", "success").await?;

    let syncs = scrape(&app, "/metrics/syncs").await?;
    let hist_workers = syncs
        .lines()
        .filter(|l| l.starts_with("hustsync_sync_duration_seconds_count{"))
        .count();
    assert_eq!(hist_workers, 4096);
    assert!(
        syncs
            .lines()
            .any(|l| l == r#"hustsync_sync_duration_seconds_count{result="success",worker="w0"} 2"#),
        "already-admitted worker `w0` stopped recording histogram observations"
    );
    assert!(
        !syncs.contains(r#"worker="w4096""#),
        "overflow worker `w4096` was admitted after churning retired workers"
    );
    Ok(())
}

#[tokio::test]
async fn canonical_path_ids_and_delete_worker_prune_live_tracking() -> Res {
    let (mgr, _dir) = contract::manager_with(None);
    let app = Arc::clone(&mgr).make_router();
    register(&app, "w-canon", "http://127.0.0.1:9/").await?;

    let spoofed = |status: &str| {
        let zero = "1970-01-01T00:00:00Z";
        json!({
            "name": "spoof-m", "worker": "spoof-w", "upstream": "rsync://up/m/", "size": "",
            "error_msg": "boom", "last_update": zero, "last_started": zero, "last_ended": zero,
            "next_schedule": zero, "status": status, "is_master": true
        })
    };

    assert_eq!(
        post(
            &app,
            "/workers/w-canon/jobs/m-canon",
            spoofed("pre-syncing")
        )
        .await?,
        StatusCode::OK
    );
    // Flushing disabled jobs while `m-canon` is live must not evict its in-flight attempt start.
    let flush_resp = app
        .clone()
        .oneshot(Request::delete("/jobs/disabled").body(Body::empty())?)
        .await?;
    assert_eq!(flush_resp.status(), StatusCode::OK);
    assert_eq!(
        post(&app, "/workers/w-canon/jobs/m-canon", spoofed("failed")).await?,
        StatusCode::OK
    );

    assert_eq!(
        mgr.streaks.all(),
        vec![(("m-canon".to_string(), "w-canon".to_string()), 1)]
    );
    let mirrors = scrape(&app, "/metrics/mirrors").await?;
    let syncs = scrape(&app, "/metrics/syncs").await?;
    for body in [&mirrors, &syncs] {
        assert!(body.contains(r#"mirror="m-canon""#), "{body}");
        assert!(body.contains(r#"worker="w-canon""#), "{body}");
        assert!(
            !body.contains("spoof-m") && !body.contains("spoof-w"),
            "spoofed body identifiers leaked into metrics:\n{body}"
        );
    }
    assert!(
        syncs
            .lines()
            .any(|l| l
                == r#"hustsync_sync_duration_seconds_count{result="failed",worker="w-canon"} 1"#),
        "live attempt_starts lost during flush:\n{syncs}"
    );

    // Deleting the worker must prune its streaks even when mirror_status rows remain unflushed.
    report(&app, "w-canon", "m-inflight", "pre-syncing").await?;
    let del_resp = app
        .clone()
        .oneshot(Request::delete("/workers/w-canon").body(Body::empty())?)
        .await?;
    assert_eq!(del_resp.status(), StatusCode::OK);
    assert!(
        mgr.streaks.all().is_empty(),
        "DELETE /workers did not prune worker streaks: {:?}",
        mgr.streaks.all()
    );
    Ok(())
}
