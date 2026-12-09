use chrono::{DateTime, Local, Utc};
use hustsync_internal::status::SyncStatus;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use tokio::sync::mpsc;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::JobMessage;
use crate::provider::{MirrorProvider, ProviderError};

#[derive(Clone, Copy)]
#[allow(clippy::enum_variant_names)]
enum PrePhase {
    PreJob,
    PreExec,
}

#[derive(Clone, Copy, Debug)]
#[allow(clippy::enum_variant_names)]
enum PostPhase {
    PostExec,
    PostSuccess,
    PostFail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtrlAction {
    Start,
    Stop,       // stop syncing keep the job
    Disable,    // disable the job; actor remains available for later commands
    Restart,    // restart syncing
    Ping,       // actor no-op; HTTP ping is handled before actor dispatch
    Halt,       // worker halts
    ForceStart, // ignore concurrent limit
}

pub const STATE_NONE: u32 = 0; // empty state
pub const STATE_READY: u32 = 1; // ready to run, able to schedule
pub const STATE_PAUSED: u32 = 2; // paused by jobStop
pub const STATE_DISABLED: u32 = 3; // disabled by jobDisable
pub const STATE_HALTING: u32 = 4; // worker is halting

#[derive(Clone)]
pub struct MirrorJob {
    pub name: Box<str>,
    pub tx: mpsc::Sender<CtrlAction>,
    pub state: Arc<AtomicU32>,
    pub disabled: Arc<tokio::sync::Notify>,
    pub interval: Duration,
    pub cron: Option<hustsync_config_parser::Cron>,
    pub is_daemon: bool,
}

impl MirrorJob {
    /// When the job runs next after `after`: `after + interval` for resident daemon jobs,
    /// else the cron schedule if set, else `after + interval`.
    pub fn next_run(&self, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.is_daemon {
            return Some(after + self.interval);
        }
        let Some(cron) = &self.cron else {
            return Some(after + self.interval);
        };
        match cron.find_next_occurrence(&after.with_timezone(&Local), false) {
            Ok(t) => Some(t.to_utc()),
            Err(e) => {
                tracing::error!(mirror = %self.name, error = %e, "cron has no future occurrence");
                None
            }
        }
    }

    pub fn state(&self) -> u32 {
        self.state.load(Ordering::Acquire)
    }

    pub fn set_state(&self, state: u32) {
        self.state.store(state, Ordering::Release);
    }

    pub async fn send_ctrl(
        &self,
        action: CtrlAction,
    ) -> Result<(), mpsc::error::SendError<CtrlAction>> {
        self.tx.send(action).await
    }
}

pub struct JobActor {
    pub name: Box<str>,
    pub rx: mpsc::Receiver<CtrlAction>,
    pub state: Arc<AtomicU32>,
    pub disabled: Arc<tokio::sync::Notify>,
    pub manager_tx: mpsc::Sender<JobMessage>,
    pub semaphore: Arc<tokio::sync::Semaphore>,
    pub provider: Arc<dyn MirrorProvider>,
    pub hooks: Arc<Vec<Arc<dyn crate::hooks::JobHook>>>,
    pub running: Arc<AtomicUsize>,
}

struct RunningGuard(Arc<AtomicUsize>);

impl RunningGuard {
    fn new(running: Arc<AtomicUsize>) -> Self {
        running.fetch_add(1, Ordering::Relaxed);
        Self(running)
    }
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What one sync run takes from its actor.
struct Run {
    name: Box<str>,
    provider: Arc<dyn MirrorProvider>,
    semaphore: Arc<tokio::sync::Semaphore>,
    manager_tx: mpsc::Sender<JobMessage>,
    state: Arc<AtomicU32>,
    hooks: Arc<Vec<Arc<dyn crate::hooks::JobHook>>>,
    running: Arc<AtomicUsize>,
}

struct RunningJob {
    done: tokio::task::JoinHandle<Result<(), ProviderError>>,
    cancel: CancellationToken,
}

impl JobActor {
    pub fn new(
        name: String,
        manager_tx: mpsc::Sender<JobMessage>,
        semaphore: Arc<tokio::sync::Semaphore>,
        provider: Box<dyn MirrorProvider>,
        hooks: Vec<Arc<dyn crate::hooks::JobHook>>,
    ) -> (MirrorJob, Self) {
        let (tx, rx) = mpsc::channel(32);
        let state = Arc::new(AtomicU32::new(STATE_NONE));
        let disabled = Arc::new(tokio::sync::Notify::new());
        let interval = provider.interval();

        let name: Box<str> = name.into_boxed_str();

        let is_daemon = provider.daemon();
        let job = MirrorJob {
            name: name.clone(),
            tx,
            state: Arc::clone(&state),
            disabled: Arc::clone(&disabled),
            interval,
            cron: None,
            is_daemon,
        };

        let actor = JobActor {
            name,
            rx,
            state,
            disabled,
            manager_tx,
            semaphore,
            provider: Arc::from(provider),
            hooks: Arc::new(hooks),
            running: Arc::new(AtomicUsize::new(0)),
        };

        (job, actor)
    }

    pub fn with_running(mut self, running: Arc<AtomicUsize>) -> Self {
        self.running = running;
        self
    }

    fn make_hook_ctx(
        name: &str,
        provider: &Arc<dyn MirrorProvider>,
        attempt: u32,
    ) -> crate::hooks::HookCtx {
        crate::hooks::HookCtx {
            mirror_name: name.to_string(),
            working_dir: provider.working_dir().to_path_buf(),
            upstream_url: provider.upstream().to_string(),
            log_dir: provider.log_dir().to_path_buf(),
            log_file: provider.log_file().to_path_buf(),
            attempt,
            env: std::collections::HashMap::new(),
        }
    }

    /// Run `pre_*` hooks in config order. Returns `Ok(n)` where `n` is
    /// the number of hooks that ran successfully (for LIFO teardown on
    /// failure), or `Err((n, e))` carrying both the completed count and
    /// the error that aborted the pipeline.
    async fn run_pre(
        phase: PrePhase,
        hooks: &[Arc<dyn crate::hooks::JobHook>],
        ctx: &mut crate::hooks::HookCtx,
    ) -> Result<usize, (usize, crate::hooks::HookError)> {
        for (i, hook) in hooks.iter().enumerate() {
            let res = match phase {
                PrePhase::PreJob => hook.pre_job(ctx).await,
                PrePhase::PreExec => hook.pre_exec(ctx).await,
            };
            if let Err(e) = res {
                return Err((i, e));
            }
        }
        Ok(hooks.len())
    }

    /// Run `post_*` hooks LIFO over the first `count` hooks (config
    /// order, reversed). Errors from post-hooks are logged but never
    /// surface back to the caller: the sync's success / fail outcome
    /// is fixed by the time post-hooks run.
    async fn run_post(
        phase: PostPhase,
        hooks: &[Arc<dyn crate::hooks::JobHook>],
        count: usize,
        ctx: &mut crate::hooks::HookCtx,
    ) {
        let _ = Self::run_post_checked(phase, hooks, count, ctx).await;
    }

    async fn run_post_filtered(
        phase: PostPhase,
        hooks: &[Arc<dyn crate::hooks::JobHook>],
        count: usize,
        ctx: &mut crate::hooks::HookCtx,
        fatal_only: Option<bool>,
    ) -> Result<(), crate::hooks::HookError> {
        for hook in hooks.iter().take(count).rev() {
            if let Some(want) = fatal_only
                && hook.fail_on_post_success_error() != want
            {
                continue;
            }
            let res = match phase {
                PostPhase::PostExec => hook.post_exec(ctx).await,
                PostPhase::PostSuccess => hook.post_success(ctx).await,
                PostPhase::PostFail => hook.post_fail(ctx).await,
            };
            if let Err(e) = res {
                tracing::warn!("hook {} failed in {:?}: {}", hook.name(), phase, e);
                if fatal_only == Some(true) {
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    async fn run_post_checked(
        phase: PostPhase,
        hooks: &[Arc<dyn crate::hooks::JobHook>],
        count: usize,
        ctx: &mut crate::hooks::HookCtx,
    ) -> Result<(), crate::hooks::HookError> {
        if matches!(phase, PostPhase::PostSuccess) {
            if let Err(e) = Self::run_post_filtered(phase, hooks, count, ctx, Some(true)).await {
                let _ =
                    Self::run_post_filtered(PostPhase::PostFail, hooks, count, ctx, Some(false))
                        .await;
                return Err(e);
            }
            return Self::run_post_filtered(phase, hooks, count, ctx, Some(false)).await;
        }
        Self::run_post_filtered(phase, hooks, count, ctx, None).await
    }

    async fn report_status(
        manager_tx: &mpsc::Sender<JobMessage>,
        name: &str,
        status: SyncStatus,
        msg: String,
        schedule: bool,
        retrying: bool,
        provider: &Arc<dyn MirrorProvider>,
    ) {
        let _ = manager_tx
            .send(JobMessage {
                status,
                name: name.to_string(),
                msg,
                schedule,
                upstream: provider.upstream().to_string(),
                size: provider.data_size().await,
                is_master: provider.is_master(),
                retrying,
            })
            .await;
    }

    /// Narrow shim between the retry loop and the provider trait.
    ///
    /// Collects every call-site parameter that the provider contract's
    /// `RunContext` will carry (attempt index, cancellation token, env
    /// overrides) in one function so that when the trait signature grows
    /// the diff is contained here.
    async fn invoke_provider(
        provider: &dyn MirrorProvider,
        attempt: u32,
        env: std::collections::HashMap<String, String>,
        cancel: CancellationToken,
    ) -> Result<(), ProviderError> {
        let ctx = crate::provider::RunContext {
            cancel,
            attempt,
            env,
        };
        provider.run(ctx).await
    }

    #[allow(clippy::cognitive_complexity)]
    async fn run_sync_loop(
        run: Run,
        force: bool,
        cancel: CancellationToken,
    ) -> Result<(), ProviderError> {
        let Run {
            name,
            provider,
            semaphore,
            manager_tx,
            state,
            hooks,
            running,
        } = run;
        // 1. Acquire semaphore (Concurrency control)
        let _permit = if force || provider.daemon() {
            tracing::info!("Job {} runs without a concurrency slot", name);
            None
        } else {
            tracing::debug!("Job {} waiting for semaphore...", name);
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(ProviderError::Terminated),
                permit = semaphore.acquire_owned() => Some(permit.map_err(|_| ProviderError::Execution {
                    code: -1,
                    msg: "semaphore closed".into(),
                })?),
            }
        };
        if cancel.is_cancelled() {
            return Err(ProviderError::Terminated);
        }
        let _running = RunningGuard::new(running);

        let report = |status: SyncStatus, msg: String, schedule: bool| {
            Self::report_status(&manager_tx, &name, status, msg, schedule, false, &provider)
        };
        report(SyncStatus::PreSyncing, String::new(), false).await;

        // 2. pre_job — runs once before the retry loop.
        let mut hook_ctx = Self::make_hook_ctx(&name, &provider, 0);
        let pre_job_count = match Self::run_pre(PrePhase::PreJob, &hooks, &mut hook_ctx).await {
            Ok(n) => n,
            Err((n, e)) => {
                tracing::warn!("Job {} pre_job hook aborted: {}", name, e);
                Self::run_post(PostPhase::PostFail, &hooks, n, &mut hook_ctx).await;
                if cancel.is_cancelled() {
                    if state.load(Ordering::Acquire) == STATE_HALTING {
                        report(SyncStatus::Failed, "worker stopped".into(), false).await;
                    }
                    return Err(ProviderError::Terminated);
                }
                let msg = format!("error exec hook pre_job: {e}");
                let schedule = state.load(Ordering::Acquire) == STATE_READY;
                report(SyncStatus::Failed, msg.clone(), schedule).await;
                return Err(ProviderError::Execution { code: -1, msg });
            }
        };

        // 3. Retry Loop
        let retries = provider.retry();
        for i in 0..retries {
            if i > 0 {
                tracing::info!("Job {} retrying sync (attempt {}/{})", name, i + 1, retries);
            }
            hook_ctx.attempt = i + 1;

            // 3a. pre_exec — may rotate log files, mutate ctx.env / ctx.log_file.
            let pre_exec_res = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    Self::run_post(PostPhase::PostFail, &hooks, pre_job_count, &mut hook_ctx).await;
                    if state.load(Ordering::Acquire) == STATE_HALTING {
                        report(SyncStatus::Failed, "worker stopped".into(), false).await;
                    }
                    return Err(ProviderError::Terminated);
                }
                res = Self::run_pre(PrePhase::PreExec, &hooks, &mut hook_ctx) => res,
            };
            let pre_exec_count = match pre_exec_res {
                Ok(n) => n,
                Err((n, e)) => {
                    tracing::warn!("Job {} pre_exec hook aborted: {}", name, e);
                    Self::run_post(PostPhase::PostFail, &hooks, n, &mut hook_ctx).await;
                    Self::run_post(PostPhase::PostFail, &hooks, pre_job_count, &mut hook_ctx).await;
                    if cancel.is_cancelled() {
                        if state.load(Ordering::Acquire) == STATE_HALTING {
                            report(SyncStatus::Failed, "worker stopped".into(), false).await;
                        }
                        return Err(ProviderError::Terminated);
                    }
                    let msg = format!("error exec hook pre_exec: {e}");
                    let schedule = state.load(Ordering::Acquire) == STATE_READY;
                    report(SyncStatus::Failed, msg.clone(), schedule).await;
                    return Err(ProviderError::Execution { code: -1, msg });
                }
            };

            report(SyncStatus::Syncing, "".into(), false).await;

            // 3b. Provider run with hook-injected env.
            let provider_env = hook_ctx.env.clone();
            let run_result =
                Self::invoke_provider(provider.as_ref(), i, provider_env, cancel.clone()).await;

            // 3c. post_exec always runs, regardless of success/fail.
            Self::run_post(PostPhase::PostExec, &hooks, pre_exec_count, &mut hook_ctx).await;

            match run_result {
                Ok(_) if provider.daemon() => {
                    tracing::warn!("Resident job {} exited cleanly, restarting", name);
                    Self::run_post(PostPhase::PostFail, &hooks, pre_exec_count, &mut hook_ctx)
                        .await;
                    let current_state = state.load(Ordering::Acquire);
                    if cancel.is_cancelled()
                        || matches!(current_state, STATE_PAUSED | STATE_DISABLED)
                    {
                        return Err(ProviderError::Terminated);
                    }
                    if i == retries - 1 {
                        let is_ready = current_state == STATE_READY;
                        report(
                            SyncStatus::Failed,
                            "resident process exited unexpectedly".into(),
                            is_ready,
                        )
                        .await;
                    }
                }
                Ok(_) => {
                    tracing::info!("Job {} sync succeeded", name);
                    let post_res = Self::run_post_checked(
                        PostPhase::PostSuccess,
                        &hooks,
                        pre_exec_count,
                        &mut hook_ctx,
                    )
                    .await;
                    let is_ready = state.load(Ordering::Acquire) == STATE_READY;
                    if let Err(e) = post_res {
                        report(SyncStatus::Failed, e.to_string(), is_ready).await;
                        return Err(ProviderError::Execution {
                            code: -1,
                            msg: e.to_string(),
                        });
                    }
                    report(SyncStatus::Success, "".into(), is_ready).await;
                    return Ok(());
                }
                Err(e) => {
                    tracing::warn!(
                        "Job {} sync failed: {} (see log: {})",
                        name,
                        e,
                        provider.log_file().display()
                    );
                    Self::run_post(PostPhase::PostFail, &hooks, pre_exec_count, &mut hook_ctx)
                        .await;

                    let current_state = state.load(Ordering::Acquire);
                    if current_state == STATE_HALTING {
                        report(SyncStatus::Failed, "worker stopped".into(), false).await;
                        return Err(ProviderError::Terminated);
                    }
                    if cancel.is_cancelled()
                        || current_state == STATE_PAUSED
                        || current_state == STATE_DISABLED
                    {
                        tracing::info!(
                            "Job {} was terminated by user (state {}), not reporting as Failed.",
                            name,
                            current_state
                        );
                        return Err(ProviderError::Terminated);
                    }

                    let is_last_retry = i == retries - 1;
                    let is_ready = current_state == STATE_READY;
                    Self::report_status(
                        &manager_tx,
                        &name,
                        SyncStatus::Failed,
                        e.to_string(),
                        is_last_retry && is_ready,
                        !is_last_retry,
                        &provider,
                    )
                    .await;

                    if let ProviderError::Terminated = e {
                        return Err(e);
                    }
                }
            }
        }

        Ok(())
    }

    fn spawn_run(&self, force: bool) -> RunningJob {
        let run = Run {
            name: self.name.clone(),
            provider: Arc::clone(&self.provider),
            semaphore: Arc::clone(&self.semaphore),
            manager_tx: self.manager_tx.clone(),
            state: Arc::clone(&self.state),
            hooks: Arc::clone(&self.hooks),
            running: Arc::clone(&self.running),
        };
        let cancel = CancellationToken::new();
        let done = tokio::spawn(Self::run_sync_loop(run, force, cancel.clone()));
        RunningJob { done, cancel }
    }

    /// Cancels a running sync and waits for it to wind down.
    async fn cancel_run(run: Option<RunningJob>) {
        if let Some(r) = run {
            r.cancel.cancel();
            let _ = r.done.await;
        }
    }

    #[allow(clippy::cognitive_complexity)]
    pub async fn run(mut self) {
        tracing::debug!("Job actor {} started", self.name);

        let mut running: Option<RunningJob> = None;
        let mut force_next = false;

        loop {
            if let Some(r) = &mut running {
                tokio::select! {
                    res = &mut r.done => {
                        running = None;
                        let sync_result = res.unwrap_or(Err(ProviderError::Terminated));
                        match sync_result {
                            Ok(_) => {
                                self.state.store(STATE_NONE, Ordering::Release);
                            }
                            Err(ProviderError::Terminated) => {}
                            Err(_) => {
                                self.state.store(STATE_NONE, Ordering::Release);
                            }
                        }
                    }
                    Some(ctrl) = self.rx.recv() => {
                        match ctrl {
                            CtrlAction::Stop => {
                                self.state.store(STATE_PAUSED, Ordering::Release);
                                Self::cancel_run(running.take()).await;
                            }
                            CtrlAction::Disable => {
                                self.state.store(STATE_DISABLED, Ordering::Release);
                                Self::cancel_run(running.take()).await;
                                self.disabled.notify_waiters();
                            }
                            CtrlAction::Restart => {
                                tracing::info!("Job {} restarting, terminating current process...", self.name);
                                Self::cancel_run(running.take()).await;
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                self.state.store(STATE_READY, Ordering::Release);
                                running = Some(self.spawn_run(false));
                            }
                            CtrlAction::ForceStart => {
                                tracing::warn!("Job {} received ForceStart while already running. Treating as deferred.", self.name);
                                force_next = true;
                            }
                            CtrlAction::Halt => {
                                self.state.store(STATE_HALTING, Ordering::Release);
                                Self::cancel_run(running.take()).await;
                                return;
                            }
                            _ => {}
                        }
                    }
                }
            } else {
                match self.rx.recv().await {
                    Some(CtrlAction::Start) | Some(CtrlAction::Restart) => {
                        self.state.store(STATE_READY, Ordering::Release);
                        let force = force_next;
                        force_next = false;
                        running = Some(self.spawn_run(force));
                    }
                    Some(CtrlAction::ForceStart) => {
                        self.state.store(STATE_READY, Ordering::Release);
                        force_next = false;
                        running = Some(self.spawn_run(true));
                    }
                    Some(CtrlAction::Stop) => {
                        self.state.store(STATE_PAUSED, Ordering::Release);
                    }
                    Some(CtrlAction::Disable) => {
                        self.state.store(STATE_DISABLED, Ordering::Release);
                        self.disabled.notify_waiters();
                    }
                    Some(CtrlAction::Halt) => {
                        if !matches!(
                            self.state.load(Ordering::Acquire),
                            STATE_PAUSED | STATE_DISABLED
                        ) {
                            self.state.store(STATE_HALTING, Ordering::Release);
                        }
                        return;
                    }
                    Some(CtrlAction::Ping) => {}
                    None => break,
                }
            }
        }
        tracing::debug!("Job actor {} exited", self.name);
    }
}

#[cfg(test)]
mod tests {
    use chrono::Timelike;

    use super::*;

    fn job(cron: Option<&str>) -> Result<MirrorJob, Box<dyn std::error::Error>> {
        let (tx, _) = mpsc::channel(1);
        Ok(MirrorJob {
            name: "m".into(),
            tx,
            state: Arc::new(AtomicU32::new(STATE_NONE)),
            disabled: Arc::new(tokio::sync::Notify::new()),
            interval: Duration::from_secs(3600),
            cron: cron.map(str::parse).transpose()?,
            is_daemon: false,
        })
    }

    #[test]
    fn next_run_follows_cron_when_set() -> Result<(), Box<dyn std::error::Error>> {
        let now = Utc::now();
        assert_eq!(
            job(None)?.next_run(now),
            Some(now + Duration::from_secs(3600))
        );
        let at = job(Some("*/30 * * * *"))?
            .next_run(now)
            .ok_or("missing cron run")?;
        assert!(at > now && at <= now + Duration::from_secs(1800));
        let local = at.with_timezone(&Local);
        assert_eq!((local.minute() % 30, local.second()), (0, 0));
        assert_eq!(job(Some("0 0 31 2 *"))?.next_run(now), None);
        Ok(())
    }

    #[test]
    fn next_run_ignores_cron_for_daemon_jobs() -> Result<(), Box<dyn std::error::Error>> {
        let now = Utc::now();
        for expr in ["0 0 1 1 *", "0 0 31 2 *"] {
            let mut daemon = job(Some(expr))?;
            daemon.is_daemon = true;
            assert_eq!(daemon.next_run(now), Some(now + Duration::from_secs(3600)));
        }
        Ok(())
    }
}

#[cfg(test)]
mod post_hook_tests {
    use super::*;

    #[tokio::test]
    async fn fatal_post_success_failure_skips_status_success_and_runs_post_fail() {
        use std::collections::HashMap;
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

        use async_trait::async_trait;

        use crate::hooks::{HookCtx, HookError, JobHook};

        struct FatalFailHook;
        #[async_trait]
        impl JobHook for FatalFailHook {
            fn name(&self) -> &str {
                "fatal"
            }
            fn fail_on_post_success_error(&self) -> bool {
                true
            }
            async fn post_success(&self, _ctx: &mut HookCtx) -> Result<(), HookError> {
                Err(HookError::config("fatal", "publish failed"))
            }
        }

        struct StatusHook {
            ok_ran: Arc<AtomicBool>,
            fail_ran: Arc<AtomicBool>,
        }
        #[async_trait]
        impl JobHook for StatusHook {
            fn name(&self) -> &str {
                "status"
            }
            async fn post_success(&self, _ctx: &mut HookCtx) -> Result<(), HookError> {
                self.ok_ran.store(true, AtomicOrdering::SeqCst);
                Ok(())
            }
            async fn post_fail(&self, _ctx: &mut HookCtx) -> Result<(), HookError> {
                self.fail_ran.store(true, AtomicOrdering::SeqCst);
                Ok(())
            }
        }

        let ok_ran = Arc::new(AtomicBool::new(false));
        let fail_ran = Arc::new(AtomicBool::new(false));
        let hooks: Vec<Arc<dyn JobHook>> = vec![
            Arc::new(FatalFailHook),
            Arc::new(StatusHook {
                ok_ran: Arc::clone(&ok_ran),
                fail_ran: Arc::clone(&fail_ran),
            }),
        ];
        let mut ctx = HookCtx {
            mirror_name: "m".into(),
            working_dir: PathBuf::new(),
            upstream_url: String::new(),
            log_dir: PathBuf::new(),
            log_file: PathBuf::new(),
            attempt: 0,
            env: HashMap::new(),
        };
        let res = JobActor::run_post_checked(PostPhase::PostSuccess, &hooks, 2, &mut ctx).await;
        assert!(res.is_err());
        assert!(!ok_ran.load(AtomicOrdering::SeqCst));
        assert!(fail_ran.load(AtomicOrdering::SeqCst));
    }
}
