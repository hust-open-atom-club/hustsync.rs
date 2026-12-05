//! Runs the manager or a worker under the Windows service control manager.

use std::{
    process,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

use anyhow::Result;
use tokio::sync::Notify;
use windows_services::{Command, Service};

use crate::{Cli, block_on};

/// Serves `cli` until the service is stopped; a role failing or exiting before Stop exits the process so recovery actions apply.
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
            }
            _ => {}
        })
        .map_err(anyhow::Error::msg);
    if let Some(t) = task.take() {
        let _ = t.join();
    }
    res
}
