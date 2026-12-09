//! Status messages a job reports while syncing.

#![cfg(unix)]

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use hustsync_internal::status::SyncStatus;
use hustsync_worker::{
    JobMessage, MirrorJob,
    hooks::{HookCtx, HookError, JobHook},
    job::{CtrlAction, JobActor, STATE_PAUSED},
    provider::{
        CommonProviderConfig, ProviderError, ProviderType,
        cmd_provider::{CmdProvider, CmdProviderConfig},
    },
};
use tempfile::TempDir;
use tokio::sync::{Semaphore, mpsc};

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;
type Actor = (MirrorJob, mpsc::Receiver<JobMessage>, Arc<Semaphore>);

/// A job actor whose provider `make` builds, sharing a semaphore with `permits` slots.
fn spawn_with(
    dir: &TempDir,
    retry: u32,
    hooks: Vec<Arc<dyn JobHook>>,
    permits: usize,
    make: impl FnOnce(CmdProviderConfig) -> Result<CmdProvider, ProviderError>,
) -> Res<Actor> {
    let path = |p: &str| dir.path().join(p).to_string_lossy().into_owned();
    let provider = make(CmdProviderConfig {
        common: CommonProviderConfig {
            name: "m".into(),
            upstream_url: String::new(),
            working_dir: path("data"),
            log_dir: path("log"),
            log_file: path("log/latest.log"),
            interval: Duration::from_secs(3600),
            retry,
            timeout: Duration::from_secs(60),
            env: HashMap::new(),
            is_master: true,
            success_exit_codes: vec![],
            runner: Default::default(),
        },
        command: String::new(),
        fail_on_match: None,
        size_pattern: None,
    })?;
    let (tx, rx) = mpsc::channel::<JobMessage>(32);
    let sem = Arc::new(Semaphore::new(permits));
    let (job, actor) = JobActor::new("m".into(), tx, Arc::clone(&sem), Box::new(provider), hooks);
    tokio::spawn(actor.run());
    Ok((job, rx, sem))
}

/// A job actor running `command`.
fn spawn(
    dir: &TempDir,
    command: &str,
    retry: u32,
    hooks: Vec<Arc<dyn JobHook>>,
    permits: usize,
) -> Res<Actor> {
    spawn_with(dir, retry, hooks, permits, |mut cfg| {
        cfg.command = command.into();
        CmdProvider::new(cfg)
    })
}

async fn next(rx: &mut mpsc::Receiver<JobMessage>, secs: u64) -> Option<JobMessage> {
    tokio::time::timeout(Duration::from_secs(secs), rx.recv())
        .await
        .ok()
        .flatten()
}

async fn status(rx: &mut mpsc::Receiver<JobMessage>, secs: u64) -> Res<SyncStatus> {
    Ok(next(rx, secs).await.ok_or("no report")?.status)
}

struct Broken;

#[async_trait]
impl JobHook for Broken {
    fn name(&self) -> &str {
        "broken"
    }

    async fn pre_job(&self, _ctx: &mut HookCtx) -> Result<(), HookError> {
        Err(HookError::config("broken", "no disk"))
    }
}

#[tokio::test]
async fn failed_pre_job_hook_reports_and_reschedules() -> Res {
    let dir = TempDir::new()?;
    let (job, mut rx, _sem) = spawn(&dir, "true", 2, vec![Arc::new(Broken)], 1)?;
    job.send_ctrl(CtrlAction::Start).await?;
    assert_eq!(status(&mut rx, 10).await?, SyncStatus::PreSyncing);
    let failed = next(&mut rx, 10).await.ok_or("no report")?;
    assert_eq!((failed.status, failed.schedule), (SyncStatus::Failed, true));
    assert!(
        failed.msg.starts_with("error exec hook pre_job: "),
        "{}",
        failed.msg
    );
    Ok(())
}

#[tokio::test]
async fn stop_while_waiting_for_a_slot_skips_the_run() -> Res {
    let dir = TempDir::new()?;
    let (job, mut rx, sem) = spawn(&dir, "true", 1, vec![], 1)?;
    let held = Arc::clone(&sem).acquire_owned().await?;
    job.send_ctrl(CtrlAction::Start).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    job.send_ctrl(CtrlAction::Stop).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(held);
    assert!(next(&mut rx, 2).await.is_none());
    assert_eq!(job.state(), STATE_PAUSED);
    Ok(())
}

#[tokio::test]
async fn restart_cancels_the_running_sync() -> Res {
    let dir = TempDir::new()?;
    let (job, mut rx, _sem) = spawn(&dir, "sleep 30", 1, vec![], 1)?;
    job.send_ctrl(CtrlAction::Start).await?;
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::PreSyncing);
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::Syncing);
    job.send_ctrl(CtrlAction::Restart).await?;
    assert_eq!(status(&mut rx, 10).await?, SyncStatus::PreSyncing);
    Ok(())
}

#[tokio::test]
async fn stop_during_sync_reports_nothing() -> Res {
    let dir = TempDir::new()?;
    let (job, mut rx, _sem) = spawn(&dir, "sleep 30", 1, vec![], 1)?;
    job.send_ctrl(CtrlAction::Start).await?;
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::PreSyncing);
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::Syncing);
    job.send_ctrl(CtrlAction::Stop).await?;
    assert!(next(&mut rx, 5).await.is_none());
    assert_eq!(job.state(), STATE_PAUSED);
    Ok(())
}

#[tokio::test]
async fn daemons_run_without_a_slot() -> Res {
    let dir = TempDir::new()?;
    let (job, mut rx, sem) = spawn_with(&dir, 1, vec![], 1, |cfg| {
        CmdProvider::with_argv(cfg, ProviderType::Lsyncd, vec!["sleep".into(), "30".into()])
    })?;
    let _held = Arc::clone(&sem).acquire_owned().await?;
    job.send_ctrl(CtrlAction::Start).await?;
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::PreSyncing);
    assert_eq!(status(&mut rx, 5).await?, SyncStatus::Syncing);
    job.send_ctrl(CtrlAction::Stop).await?;
    Ok(())
}

#[tokio::test]
async fn failed_attempt_before_retry_success_keeps_retrying_flag() -> Res {
    let dir = TempDir::new()?;
    let script = dir.path().join("flaky.sh");
    let flag = dir.path().join("ran");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nif [ -f '{}' ]; then exit 0; else touch '{}'; exit 1; fi\n",
            flag.display(),
            flag.display()
        ),
    )?;
    let cmd = format!("sh {}", script.display());
    let (job, mut rx, _sem) = spawn(&dir, &cmd, 2, vec![], 1)?;
    job.send_ctrl(CtrlAction::Start).await?;

    let mut seen = Vec::new();
    for _ in 0..5 {
        let msg = next(&mut rx, 10).await.ok_or("missing status message")?;
        seen.push((msg.status, msg.retrying, msg.schedule));
    }
    assert_eq!(
        seen,
        vec![
            (SyncStatus::PreSyncing, false, false),
            (SyncStatus::Syncing, false, false),
            (SyncStatus::Failed, true, false),
            (SyncStatus::Syncing, false, false),
            (SyncStatus::Success, false, true),
        ]
    );
    Ok(())
}
