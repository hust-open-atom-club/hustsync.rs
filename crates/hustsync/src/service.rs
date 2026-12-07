//! Runs the manager or a worker under the Windows service control manager.

use std::{
    process,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::Result;
use tokio::sync::Notify;
use windows_services::{Command, Service};

use crate::{Cli, block_on};

/// How long a Stop waits for the role thread before the process exits anyway.
const STOP_JOIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Serves `cli` until the service is stopped; a role failing or exiting before Stop exits the process so recovery actions apply.
///
/// The service is reported stopped only after the role thread has finished:
/// the Stop callback joins it (bounded), so a later `sc start` cannot race a
/// process that still holds the port and the mirror directories.
pub fn serve(cli: Cli) -> Result<()> {
    let stop = Arc::new(Notify::new());
    let stop_requested = Arc::new(AtomicBool::new(false));
    let (mut cli, mut task) = (Some(cli), None);
    let res = Service::new()
        .can_stop()
        .run(|_, cmd| match cmd {
            Command::Start => {
                let stop = Arc::clone(&stop);
                let stop_requested = Arc::clone(&stop_requested);
                task = cli.take().map(|cli| {
                    thread::spawn(move || {
                        let res = block_on(cli, async move { stop.notified().await });
                        if let Err(e) = &res {
                            tracing::error!("{e:#}");
                        }
                        if !stop_requested.load(Ordering::Acquire) || res.is_err() {
                            process::exit(1);
                        }
                    })
                });
            }
            Command::Stop => {
                stop_requested.store(true, Ordering::Release);
                stop.notify_one();
                // windows-services reports STOPPED right after this callback
                // returns, so the role must be gone by then: join here,
                // bounded, and exit the process if the role still hangs.
                if let Some(t) = task.take() {
                    join_bounded(t);
                }
            }
            _ => {}
        })
        .map_err(anyhow::Error::msg);
    if let Some(t) = task.take() {
        // No Stop arrived; the service is going away regardless.
        join_bounded(t);
    }
    res
}

/// Joins `handle` within [`STOP_JOIN_TIMEOUT`], exiting the process on
/// timeout so a stopped service never leaves a live process behind.
///
/// Teardown can hang on a running sync child because the runner cannot kill
/// process groups on Windows yet; the hard exit keeps a service stop bounded.
fn join_bounded(handle: thread::JoinHandle<()>) {
    let deadline = Instant::now() + STOP_JOIN_TIMEOUT;
    while !handle.is_finished() {
        if Instant::now() >= deadline {
            tracing::error!(
                "service stop timed out; exiting so no live process outlives the service"
            );
            process::exit(1);
        }
        thread::sleep(Duration::from_millis(100));
    }
    let _ = handle.join();
}
