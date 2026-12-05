use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio::fs::{File, OpenOptions, create_dir_all};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use hustsync_internal::util::translate_rsync_exit_status;

use super::{
    BASE_RSYNC_ARGS, BASE_RSYNC_STAGE1_ARGS, CommonProviderConfig, MirrorProvider, ProviderError,
    ProviderType, RunContext, arm_cancel, command_cancellable, fire_cancel, impl_provider_getters,
    log_provider_failure, prepare_cancellable, resolve_log_file, rsync_env, rsync_path,
    run_child_with_cancellation, store_rsync_data_size,
};

/// Stage-1 filter rules for the `debian` profile.
///
/// Verbatim translation of `rsyncStage1Profiles["debian"]` in Go
/// `worker/two_stage_rsync_provider.go`.
const STAGE1_PROFILE_DEBIAN: &[&str] = &[
    "--include=*.diff/",
    "--include=by-hash/",
    "--exclude=*.diff/Index",
    "--exclude=Contents*",
    "--exclude=Packages*",
    "--exclude=Sources*",
    "--exclude=Release*",
    "--exclude=InRelease",
    "--exclude=i18n/*",
    "--exclude=dep11/*",
    "--exclude=installer-*/current",
    "--exclude=ls-lR*",
];

/// Stage-1 filter rules for the `debian-oldstyle` profile.
///
/// Verbatim translation of `rsyncStage1Profiles["debian-oldstyle"]` in Go
/// `worker/two_stage_rsync_provider.go`.
const STAGE1_PROFILE_DEBIAN_OLDSTYLE: &[&str] = &[
    "--exclude=Packages*",
    "--exclude=Sources*",
    "--exclude=Release*",
    "--exclude=InRelease",
    "--exclude=i18n/*",
    "--exclude=ls-lR*",
    "--exclude=dep11/*",
];

/// Return the compile-time filter-rule slice for a named stage-1 profile,
/// or `None` when the profile is unrecognised.
fn stage1_profile_options(profile: &str) -> Option<&'static [&'static str]> {
    match profile {
        "debian" => Some(STAGE1_PROFILE_DEBIAN),
        "debian-oldstyle" => Some(STAGE1_PROFILE_DEBIAN_OLDSTYLE),
        _ => None,
    }
}

/// Configuration for the two-stage rsync provider.
///
/// Both stages share most fields; only `stage1_profile` governs the
/// stage-1 filter set. The stage-2 argv is the standard rsync base
/// plus `extra_options` — identical to `RsyncProvider`.
pub struct TwoStageRsyncProviderConfig {
    pub common: CommonProviderConfig,
    pub command: String,
    pub stage1_profile: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub exclude_file: Option<String>,
    pub extra_options: Vec<String>,
    pub rsync_no_timeout: bool,
    pub rsync_timeout: Option<u32>,
    pub use_ipv6: bool,
    pub use_ipv4: bool,
}

/// Two-stage rsync provider.
///
/// Stage 1 pulls metadata-critical files first (diff indices, by-hash
/// trees) via a named profile. Stage 2 completes the full sync with
/// `--delete`. The two-stage approach keeps Debian-style mirrors
/// consistent: consumers always see either the old or the new Release
/// file paired with matching package files — never a half-updated state.
pub struct TwoStageRsyncProvider {
    config: TwoStageRsyncProviderConfig,
    data_size: Mutex<Option<String>>,
    run_lock: Mutex<()>,
    /// PID of the currently running rsync process group.
    /// 0 = not running, u32::MAX = spawning (transient), otherwise live pgid.
    running_pgid: AtomicU32,
    active_cancel: std::sync::Mutex<Option<CancellationToken>>,
}

impl TwoStageRsyncProvider {
    pub fn new(mut config: TwoStageRsyncProviderConfig) -> Result<Self, ProviderError> {
        let has_sep = config.common.upstream_url.ends_with('/')
            || (cfg!(windows) && config.common.upstream_url.ends_with('\\'));
        if !has_sep {
            return Err(ProviderError::Config(
                "rsync upstream URL should end with /".into(),
            ));
        }
        if config.common.retry == 0 {
            config.common.retry = 2;
        }
        if config.command.is_empty() {
            config.command = "rsync".to_string();
        }

        // Validate the profile at construction time so failures are reported
        // before any sync attempt rather than mid-run.
        if stage1_profile_options(config.stage1_profile.as_str()).is_none() {
            return Err(ProviderError::Config(format!(
                "unknown stage1_profile: {}",
                config.stage1_profile
            )));
        }

        Ok(Self {
            config,
            data_size: Mutex::new(None),
            run_lock: Mutex::new(()),
            running_pgid: AtomicU32::new(0),
            active_cancel: std::sync::Mutex::new(None),
        })
    }

    /// Build argv for a single stage.
    ///
    /// Stage 1 uses the named profile's filter set (no `--delete`).
    /// Stage 2 uses the standard rsync base plus `extra_options`.
    /// Both stages apply the timeout / IP / exclude-file options
    /// verbatim to match Go's `Options(stage int)` method.
    pub(crate) fn build_args_for_stage(&self, stage: u8) -> Result<Vec<String>, ProviderError> {
        let mut options: Vec<String> = match stage {
            1 => {
                // Stage-1 base — subset without --delete/--delete-after/--delay-updates
                let mut opts: Vec<String> = BASE_RSYNC_STAGE1_ARGS
                    .iter()
                    .map(|s| s.to_string())
                    .collect();
                // Append profile filter rules
                let profile_opts = stage1_profile_options(self.config.stage1_profile.as_str())
                    .ok_or_else(|| {
                        ProviderError::Config(format!(
                            "unknown stage1_profile: {}",
                            self.config.stage1_profile
                        ))
                    })?;
                opts.extend(profile_opts.iter().map(|s| s.to_string()));
                opts
            }
            2 => {
                // Stage-2 base — full sync including --delete and --delay-updates
                let mut opts: Vec<String> = BASE_RSYNC_ARGS.iter().map(|s| s.to_string()).collect();
                // Stage 2 appends extra_options (Go's p.extraOptions)
                opts.extend(self.config.extra_options.iter().cloned());
                opts
            }
            _ => {
                return Err(ProviderError::Config(format!("invalid stage: {}", stage)));
            }
        };

        // Timeout — applied to both stages (Go: if !p.rsyncNeverTimeout)
        if !self.config.rsync_no_timeout {
            let timeo = self.config.rsync_timeout.filter(|&v| v > 0).unwrap_or(120);
            options.push(format!("--timeout={}", timeo));
        }

        // IP mode — short flags `-6` / `-4` to match Go verbatim.
        if self.config.use_ipv6 {
            options.push("-6".to_string());
        } else if self.config.use_ipv4 {
            options.push("-4".to_string());
        }

        // Exclude file — both stages
        if let Some(ref exclude_file) = self.config.exclude_file {
            options.push("--exclude-from".to_string());
            options.push(exclude_file.clone());
        }

        // Positional args
        options.push(rsync_path(
            &self.config.command,
            &self.config.common.upstream_url,
        ));
        options.push(rsync_path(
            &self.config.command,
            &self.config.common.working_dir,
        ));

        Ok(options)
    }

    /// Spawn one rsync stage and await its completion, honoring the shared
    /// cancellation token.  The `log_file` handle is passed in so that both
    /// stages append to the same file (Go appends; no separator written).
    #[allow(clippy::cognitive_complexity)]
    async fn run_stage(
        &self,
        stage: u8,
        log_file: &mut File,
        effective_log_file: &str,
        ctx: &RunContext,
        run_cancel: &CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), ProviderError> {
        let args = self.build_args_for_stage(stage)?;

        let std_out_log = log_file.try_clone().await?.into_std().await;
        let std_err_log = log_file.try_clone().await?.into_std().await;

        let common = &self.config.common;
        let total_timeout = common.timeout;
        let prep_res = if let Some(d) = deadline {
            let rem = d.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                Err(ProviderError::Timeout(total_timeout))
            } else {
                tokio::time::timeout(rem, prepare_cancellable(common, run_cancel))
                    .await
                    .map_err(|_| ProviderError::Timeout(total_timeout))
                    .and_then(|r| r)
            }
        } else {
            prepare_cancellable(common, run_cancel).await
        };
        if let Err(err) = prep_res {
            self.running_pgid.store(0, Ordering::Release);
            return Err(err);
        }
        let env = rsync_env(
            common,
            self.config.username.as_ref(),
            self.config.password.as_ref(),
            effective_log_file,
            &ctx.env,
        );
        let mut cmd = match command_cancellable(
            common,
            &self.config.command,
            &args,
            common.job(effective_log_file, &env),
            run_cancel,
        )
        .await
        {
            Ok(cmd) => cmd,
            Err(err) => {
                self.running_pgid.store(0, Ordering::Release);
                return Err(err);
            }
        };
        cmd.stdout(Stdio::from(std_out_log))
            .stderr(Stdio::from(std_err_log));

        let stage_timeout = match deadline {
            None => Duration::ZERO,
            Some(d) => {
                let rem = d.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    let _ = common.runner.finish(&common.name).await;
                    return Err(ProviderError::Timeout(total_timeout));
                }
                rem
            }
        };

        tracing::info!(
            "Starting two-stage-rsync provider for {} (stage {})",
            self.config.common.name,
            stage
        );

        let mut spawned_child = match super::spawn_checked(&mut cmd, run_cancel, common).await {
            Ok(child) => child,
            Err(err) => {
                self.running_pgid.store(0, Ordering::Release);
                return Err(err);
            }
        };

        if let Some(pid) = spawned_child.id() {
            self.running_pgid.store(pid, Ordering::Release);
        } else {
            self.running_pgid.store(0, Ordering::Release);
            return Err(ProviderError::Execution {
                code: -1,
                msg: "failed to determine rsync process id".into(),
            });
        }

        let wait_result = match run_child_with_cancellation(
            &mut spawned_child,
            stage_timeout,
            run_cancel,
            &self.running_pgid,
            &self.config.common,
        )
        .await
        {
            Ok(status) => {
                if status.success() {
                    Ok(())
                } else if let Some(code) = status.code()
                    && self.config.common.success_exit_codes.contains(&code)
                {
                    tracing::info!(
                        "{} stage {} exited with code {} (in success_exit_codes allowlist)",
                        self.config.common.name,
                        stage,
                        code
                    );
                    Ok(())
                } else {
                    let (code, msg) = translate_rsync_exit_status(&status);
                    let code = code.unwrap_or(-1);
                    if let Some(ref m) = msg {
                        use tokio::io::AsyncWriteExt;
                        let _ = log_file.write_all(m.as_bytes()).await;
                        let _ = log_file.write_all(b"\n").await;
                    }
                    let msg = msg.unwrap_or_else(|| {
                        format!("rsync stage {} exited with status: {}", stage, status)
                    });
                    let kind = format!("Two-stage-rsync stage {stage}");
                    log_provider_failure(&kind, &self.config.common.name, &msg, effective_log_file)
                        .await;
                    Err(ProviderError::Execution { code, msg })
                }
            }
            Err(e) => Err(e),
        };

        // Reset pgid after each stage so terminate() is a no-op between stages
        self.running_pgid.store(0, Ordering::Release);

        wait_result
    }
}

#[async_trait]
impl MirrorProvider for TwoStageRsyncProvider {
    impl_provider_getters!(TwoStageRsyncProvider, ProviderType::TwoStageRsync);

    async fn run(&self, ctx: RunContext) -> Result<(), ProviderError> {
        if ctx.attempt > 1 {
            tracing::debug!(
                "Two-stage-rsync provider {} re-entering on attempt {}",
                self.config.common.name,
                ctx.attempt
            );
        }

        let _run_guard = self.run_lock.lock().await;

        if self.running_pgid.load(Ordering::Acquire) != 0 {
            return Err(ProviderError::AlreadyRunning);
        }
        self.running_pgid.store(u32::MAX, Ordering::Release);
        let _pgid_guard = super::PgidGuard(&self.running_pgid);

        {
            let mut size_guard = self.data_size.lock().await;
            *size_guard = None;
        }

        create_dir_all(&self.config.common.working_dir).await?;
        create_dir_all(&self.config.common.log_dir).await?;

        // Pre_exec hook may rotate the log path; honor `ctx.env`
        // before opening the file handle. Fall back to config default.
        let effective_log_file = resolve_log_file(&ctx, &self.config.common.log_file);

        // Both stages append to the same log file; stage-2 output follows
        // stage-1 without a separator to match Go's `prepareLogFile`.
        let mut log_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&effective_log_file)
            .await?;

        use tokio::io::AsyncSeekExt;
        log_file.seek(std::io::SeekFrom::End(0)).await?;

        let (run_cancel, _cancel_guard) = arm_cancel(&self.active_cancel, &ctx.cancel);
        let total_timeout = self.config.common.timeout;
        let deadline =
            (total_timeout != Duration::ZERO).then(|| tokio::time::Instant::now() + total_timeout);

        let mut result = self
            .run_stage(
                1,
                &mut log_file,
                &effective_log_file,
                &ctx,
                &run_cancel,
                deadline,
            )
            .await;
        if result.is_ok() {
            if run_cancel.is_cancelled() {
                result = Err(ProviderError::Terminated);
            } else {
                result = self
                    .run_stage(
                        2,
                        &mut log_file,
                        &effective_log_file,
                        &ctx,
                        &run_cancel,
                        deadline,
                    )
                    .await;
            }
        }
        if matches!(result, Err(ProviderError::Timeout(_))) {
            result = Err(ProviderError::Timeout(total_timeout));
        }

        self.running_pgid.store(0, Ordering::Release);

        if result.is_ok() {
            store_rsync_data_size(&self.data_size, &effective_log_file).await;
        }

        result
    }

    async fn terminate(&self) -> Result<(), ProviderError> {
        fire_cancel(&self.active_cancel);
        let raw = self.running_pgid.load(Ordering::Acquire);
        if raw != 0 && raw != u32::MAX {
            tracing::warn!(
                "Terminating two-stage-rsync provider for {}",
                self.config.common.name
            );
        }
        self.config.common.stop(&self.running_pgid).await;
        Ok(())
    }

    async fn data_size(&self) -> Option<String> {
        self.data_size.lock().await.clone()
    }
}
