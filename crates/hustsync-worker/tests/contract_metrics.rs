//! `GET /metrics` on the worker control server.

use std::{
    collections::HashMap,
    sync::{Arc, atomic::AtomicUsize},
};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt as _;
use hustsync_worker::{
    schedule::ScheduleQueue,
    server::{AppState, make_http_server},
};
use tokio::sync::{Mutex, RwLock, Semaphore};
use tower::ServiceExt;

#[tokio::test]
async fn metrics_report_jobs_queue_and_concurrency() -> Result<(), Box<dyn std::error::Error>> {
    let semaphore = Arc::new(Semaphore::new(3));
    let running = Arc::new(AtomicUsize::new(1));
    let state = Arc::new(AppState {
        jobs: Arc::new(RwLock::new(HashMap::new())),
        schedule_queue: Arc::new(Mutex::new(ScheduleQueue::new())),
        semaphore,
        running,
        concurrent: 3,
        reload_tx: None,
    });

    let resp = make_http_server(state)
        .oneshot(Request::get("/metrics").body(Body::empty())?)
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let text = String::from_utf8(resp.into_body().collect().await?.to_bytes().to_vec())?;
    for line in [
        "hustsync_worker_jobs 0",
        "hustsync_worker_jobs_running 1",
        "hustsync_worker_jobs_queued 0",
        "hustsync_worker_concurrency 3",
    ] {
        assert!(
            text.lines().any(|l| l == line),
            "missing `{line}` in\n{text}"
        );
    }
    Ok(())
}
