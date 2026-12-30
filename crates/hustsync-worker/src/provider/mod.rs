use async_trait::async_trait;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
use nix::sys::signal::{self, Signal};
#[cfg(unix)]
use nix::unistd::Pid;

use hustsync_config_parser::{MirrorConfig, WorkerConfig};
use hustsync_internal::util::{expand_tilde, format_path};

use crate::cgroup::Cgroups;

use self::cmd_provider::{CmdProvider, CmdProviderConfig};
use self::rsync_provider::{RsyncProvider, RsyncProviderConfig};
use self::two_stage_rsync_provider::{TwoStageRsyncProvider, TwoStageRsyncProviderConfig};

pub mod cmd_provider;
pub mod ftpsync;
pub mod rsync_provider;
pub mod runner;
pub mod tool;
pub mod two_stage_rsync_provider;

pub use runner::{Docker, Job, PreparedCommand, Runner};
pub use tool::Tool;

/// Base rsync arguments shared by both the standard rsync provider (full
/// sync) and the two-stage provider's stage-2 pass.
pub(crate) const BASE_RSYNC_ARGS: &[&str] = &[
    "-aHvh",
    "--no-o",
    "--no-g",
    "--stats",
    "--filter",
    "risk .~tmp~/",
    "--exclude",
    ".~tmp~/",
    "--delete",
    "--delete-after",
    "--delay-updates",
    "--safe-links",
];

/// Stage-1 subset of `BASE_RSYNC_ARGS` — omits `--delete`, `--delete-after`,
/// and `--delay-updates` so that the first pass only fetches without removing
/// anything. The delete pass is left entirely to stage 2.
pub(crate) const BASE_RSYNC_STAGE1_ARGS: &[&str] = &[
    "-aHvh",
    "--no-o",
    "--no-g",
    "--stats",
    "--filter",
    "risk .~tmp~/",
    "--exclude",
    ".~tmp~/",
    "--safe-links",
];

/// Fields shared by every provider variant.
///
/// All per-mirror values that inherit from globals (retry timings, log/mirror
/// dirs) are resolved by `build_provider` before constructing this struct, so
/// providers always receive ready-to-use absolute paths and durations.
pub struct CommonProviderConfig {
    pub name: String,
    pub upstream_url: String,
    pub working_dir: String,
    pub log_dir: String,
    pub log_file: String,
    pub interval: Duration,
    pub retry: u32,
    pub timeout: Duration,
    pub env: HashMap<String, String>,
    pub is_master: bool,
    /// Exit codes that are treated as success in addition to 0.
    ///
    /// Merged from global and per-mirror config at construction time.
    /// Rsync-specific codes are only included for rsync/two-stage-rsync
    /// providers.
    pub success_exit_codes: Vec<i32>,
    pub runner: Runner,
}

/// A spawned child paired with a Windows `KILL_ON_JOB_CLOSE` job for `Runner::Direct`.
pub(crate) struct SpawnedChild {
    child: tokio::process::Child,
    #[cfg(windows)]
    job: Option<crate::cgroup::KillOnDropJob>,
}

impl SpawnedChild {
    #[cfg(all(test, unix))]
    fn plain(child: tokio::process::Child) -> Self {
        Self { child }
    }
}

impl std::ops::Deref for SpawnedChild {
    type Target = tokio::process::Child;

    fn deref(&self) -> &Self::Target {
        &self.child
    }
}

impl std::ops::DerefMut for SpawnedChild {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.child
    }
}

impl CommonProviderConfig {
    /// Describes one run writing to `log_file` with `env`.
    pub(crate) fn job<'a>(
        &'a self,
        log_file: &'a str,
        env: &'a BTreeMap<String, String>,
    ) -> Job<'a> {
        Job {
            name: &self.name,
            dir: &self.working_dir,
            log_dir: &self.log_dir,
            log_file,
            env,
        }
    }

    /// Spawns `cmd` and hands the child to the runner, killing it if that fails.
    pub(crate) async fn spawn(
        &self,
        cmd: &mut tokio::process::Command,
    ) -> std::io::Result<SpawnedChild> {
        #[cfg(windows)]
        let direct_job = matches!(self.runner, Runner::Direct);
        #[cfg(windows)]
        let suspended = direct_job || matches!(self.runner, Runner::Cgroup(_, _));
        #[cfg(windows)]
        if suspended {
            cmd.creation_flags(windows_sys::Win32::System::Threading::CREATE_SUSPENDED);
        }

        let mut child = cmd.spawn()?;
        #[cfg(windows)]
        let job = if direct_job {
            let job = crate::cgroup::KillOnDropJob::new()?;
            if let Err(e) = job.assign(&child) {
                let _ = child.kill().await;
                return Err(e);
            }
            Some(job)
        } else {
            None
        };
        if let Err(e) = self.runner.adopt(&self.name, &child) {
            let _ = child.kill().await;
            return Err(e);
        }
        #[cfg(windows)]
        if suspended
            && let Some(pid) = child.id()
            && let Err(e) = crate::cgroup::resume_process(pid)
        {
            if let Some(j) = &job {
                let _ = j.terminate();
            }
            let _ = child.kill().await;
            return Err(e);
        }
        Ok(SpawnedChild {
            child,
            #[cfg(windows)]
            job,
        })
    }

    /// Stops the running job.
    pub(crate) async fn stop(&self, pgid: &AtomicU32) {
        self.runner.stop(&self.name, pgid).await;
    }
}

pub(crate) struct ActiveCancelGuard<'a>(&'a std::sync::Mutex<Option<CancellationToken>>);

impl Drop for ActiveCancelGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.0.lock() {
            *slot = None;
        }
    }
}

pub(crate) fn arm_cancel<'a>(
    slot: &'a std::sync::Mutex<Option<CancellationToken>>,
    parent: &CancellationToken,
) -> (CancellationToken, ActiveCancelGuard<'a>) {
    let token = parent.child_token();
    if let Ok(mut guard) = slot.lock() {
        *guard = Some(token.clone());
    }
    (token, ActiveCancelGuard(slot))
}

pub(crate) fn fire_cancel(slot: &std::sync::Mutex<Option<CancellationToken>>) {
    if let Ok(guard) = slot.lock()
        && let Some(token) = guard.as_ref()
    {
        token.cancel();
    }
}

pub(crate) async fn prepare_cancellable(
    common: &CommonProviderConfig,
    cancel: &CancellationToken,
) -> Result<(), ProviderError> {
    prepare_cancellable_with(
        &common.runner,
        &common.name,
        cancel,
        &runner::resolve_docker_bin(),
        runner::DEFAULT_DOCKER_TIMEOUTS,
    )
    .await
}

pub(crate) async fn prepare_cancellable_with(
    runner: &Runner,
    name: &str,
    cancel: &CancellationToken,
    docker_bin: &Path,
    timeouts: runner::DockerTimeouts,
) -> Result<(), ProviderError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ProviderError::Terminated),
        res = runner.prepare_with(name, docker_bin, timeouts) => {
            res?;
            if cancel.is_cancelled() {
                let _ = runner.finish_with(name, docker_bin, timeouts, true).await;
                return Err(ProviderError::Terminated);
            }
            Ok(())
        }
    }
}

pub(crate) async fn command_cancellable(
    common: &CommonProviderConfig,
    prog: &str,
    args: &[String],
    job: runner::Job<'_>,
    cancel: &CancellationToken,
) -> Result<PreparedCommand, ProviderError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            let _ = common.runner.finish_after_cancel(&common.name).await;
            Err(ProviderError::Terminated)
        }
        res = common.runner.command(prog, args, job) => {
            let cmd = res?;
            if cancel.is_cancelled() {
                let _ = common.runner.finish_after_cancel(&common.name).await;
                return Err(ProviderError::Terminated);
            }
            Ok(cmd)
        }
    }
}

/// Read the last `max_lines` non-empty lines from a log file.
/// Returns an empty string on any I/O error — callers use this for
/// best-effort diagnostic context, never for control flow.
pub(crate) async fn tail_log_file(path: &str, max_lines: usize) -> String {
    let content = match tokio::fs::read_to_string(path).await {
        Ok(c) => c,
        Err(_) => return String::new(),
    };
    let lines: Vec<&str> = content.lines().filter(|l| !l.is_empty()).collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n")
}

/// Log a provider failure with an optional tail of the log file for context.
///
/// The tail is indented so log aggregators can visually separate it from the
/// primary error line.
pub(crate) async fn log_provider_failure(kind: &str, name: &str, msg: &str, log_path: &str) {
    let tail = tail_log_file(log_path, 5).await;
    if tail.is_empty() {
        tracing::error!("{kind} failed for {name}: {msg}");
    } else {
        let indented: String = tail
            .lines()
            .map(|l| format!("    {l}"))
            .collect::<Vec<_>>()
            .join("\n");
        tracing::error!("{kind} failed for {name}: {msg}\n  log tail:\n{indented}");
    }
}

/// Sends SIGTERM to the process group `pgid`, and SIGKILL if it is not gone within 2 s.
///
/// Skips the kill entirely when `raw == 0` (not running) or `raw == u32::MAX`
/// (spawning sentinel). The leader must be reaped meanwhile, or its zombie keeps the group alive.
#[cfg(unix)]
pub(crate) async fn terminate_pgid(pgid: &AtomicU32, name: &str) {
    let raw = pgid.load(Ordering::Acquire);
    if raw == 0 || raw == u32::MAX {
        return;
    }
    let pid = Pid::from_raw(-(i32::try_from(raw).unwrap_or(i32::MAX)));
    let _ = signal::kill(pid, Signal::SIGTERM);
    tracing::debug!("{}: sent SIGTERM to pgid {}", name, raw);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if signal::kill(pid, None) == Err(nix::errno::Errno::ESRCH) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if let Err(e) = signal::kill(pid, Signal::SIGKILL) {
        tracing::debug!(
            "{}: SIGKILL pgid {}: {} (likely already exited)",
            name,
            raw,
            e
        );
    }
}

const PROVIDER_ENV_SUFFIXES: &[&str] = &[
    "MIRROR_NAME",
    "WORKING_DIR",
    "UPSTREAM_URL",
    "LOG_DIR",
    "LOG_FILE",
];

fn sync_env_keys(suffix: &str) -> (String, String) {
    (format!("HUSTSYNC_{suffix}"), format!("TUNASYNC_{suffix}"))
}

fn set_sync_env_pair(env: &mut BTreeMap<String, String>, suffix: &str, value: String) {
    let (canonical, legacy) = sync_env_keys(suffix);
    env.insert(canonical, value.clone());
    env.insert(legacy, value);
}

fn known_sync_suffix<'a>(key: &str, suffixes: &'a [&str]) -> Option<&'a str> {
    let suffix = key
        .strip_prefix("HUSTSYNC_")
        .or_else(|| key.strip_prefix("TUNASYNC_"))?;
    suffixes
        .iter()
        .copied()
        .find(|candidate| *candidate == suffix)
}

fn apply_env_layer(
    env: &mut BTreeMap<String, String>,
    layer: &HashMap<String, String>,
    suffixes: &[&str],
) {
    for (key, value) in layer {
        if known_sync_suffix(key, suffixes).is_none() {
            env.insert(key.clone(), value.clone());
        }
    }

    for suffix in suffixes {
        let (canonical, legacy) = sync_env_keys(suffix);
        match (layer.get(&canonical), layer.get(&legacy)) {
            (Some(canonical_value), Some(legacy_value)) => {
                if canonical_value != legacy_value {
                    tracing::warn!("conflicting {canonical}/{legacy}; using canonical {canonical}");
                }
                set_sync_env_pair(env, suffix, canonical_value.clone());
            }
            (Some(value), None) | (None, Some(value)) => {
                set_sync_env_pair(env, suffix, value.clone());
            }
            (None, None) => {}
        }
    }
}

/// Environment of a sync process: `HUSTSYNC_*` with `TUNASYNC_*` aliases, then config and hook layers.
pub(crate) fn provider_env(
    common: &CommonProviderConfig,
    log_file: &str,
    ctx_env: &HashMap<String, String>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for (suffix, value) in [
        ("MIRROR_NAME", common.name.as_str()),
        ("WORKING_DIR", &common.working_dir),
        ("UPSTREAM_URL", &common.upstream_url),
        ("LOG_DIR", &common.log_dir),
        ("LOG_FILE", log_file),
    ] {
        set_sync_env_pair(&mut env, suffix, value.to_owned());
    }
    apply_env_layer(&mut env, &common.env, PROVIDER_ENV_SUFFIXES);
    apply_env_layer(&mut env, ctx_env, PROVIDER_ENV_SUFFIXES);
    env
}

/// Provider environment on top of rsync's `USER` and `RSYNC_PASSWORD`.
pub(crate) fn rsync_env(
    common: &CommonProviderConfig,
    user: Option<&String>,
    password: Option<&String>,
    log_file: &str,
    ctx_env: &HashMap<String, String>,
) -> BTreeMap<String, String> {
    [("USER", user), ("RSYNC_PASSWORD", password)]
        .into_iter()
        .filter_map(|(k, v)| Some((k.to_owned(), v?.clone())))
        .chain(provider_env(common, log_file, ctx_env))
        .collect()
}

/// A local path as rsync takes it; on Windows `C:\x` would read as host `C`.
pub(crate) fn rsync_path(command: &str, p: &str) -> String {
    if cfg!(windows) {
        cygpath_with_prefix(&cygdrive_prefix(command), p)
    } else {
        p.to_owned()
    }
}

/// Rewrite `C:\x` to `<prefix>/c/x` and `\\host\share` to `//host/share`.
fn cygpath_with_prefix(prefix: &str, p: &str) -> String {
    match p.as_bytes() {
        [d, b':', rest @ ..]
            if d.is_ascii_alphabetic() && matches!(rest, [] | [b'/' | b'\\', ..]) =>
        {
            format!(
                "{}/{}{}",
                prefix.trim_end_matches('/'),
                char::from(d.to_ascii_lowercase()),
                p[2..].replace('\\', "/")
            )
        }
        [b'\\', b'\\', ..] => p.replace('\\', "/"),
        _ => p.to_owned(),
    }
}

fn parse_fstab_cygdrive(content: &str) -> Option<String> {
    for line in content.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        if let (Some(_), Some(mount), Some("cygdrive")) =
            (fields.next(), fields.next(), fields.next())
        {
            return Some(mount.trim_end_matches('/').to_owned());
        }
    }
    None
}

fn resolve_command_dir(command: &str) -> Option<std::path::PathBuf> {
    if command.contains('/') || command.contains('\\') {
        return Path::new(command)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf);
    }
    let paths = std::env::var_os("PATH")?;
    let has_exe = command
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("exe"));
    for dir in std::env::split_paths(&paths) {
        if dir.join(command).is_file() || (!has_exe && dir.join(format!("{command}.exe")).is_file())
        {
            return Some(dir);
        }
    }
    None
}

/// Resolve the cygdrive mount prefix from `etc/fstab` or the runtime DLL, avoiding `/proc/cygdrive` (which is a symlink).
fn cygdrive_prefix(command: &str) -> String {
    if let Some(bin_dir) = resolve_command_dir(command) {
        for root in [bin_dir.parent(), bin_dir.parent().and_then(Path::parent)]
            .into_iter()
            .flatten()
        {
            if let Ok(content) = std::fs::read_to_string(root.join("etc").join("fstab"))
                && let Some(prefix) = parse_fstab_cygdrive(&content)
            {
                return prefix;
            }
        }
        if bin_dir.join("msys-2.0.dll").is_file() {
            return String::new();
        }
        if bin_dir.join("cygwin1.dll").is_file() {
            return "/cygdrive".to_owned();
        }
    }
    "/cygdrive".to_owned()
}

/// Resolve the effective log file path for a sync run.
///
/// A pre-exec hook (e.g. loglimit) may have rotated the log to a
/// timestamped path and written the new path into `ctx.env`. When the
/// key is present it takes precedence; otherwise the provider's
/// configured default is used.
pub(crate) fn resolve_log_file(ctx: &RunContext, default: &str) -> String {
    match (
        ctx.env.get("HUSTSYNC_LOG_FILE"),
        ctx.env.get("TUNASYNC_LOG_FILE"),
    ) {
        (Some(canonical), Some(legacy)) => {
            if canonical != legacy {
                tracing::warn!(
                    "conflicting HUSTSYNC_LOG_FILE/TUNASYNC_LOG_FILE; using HUSTSYNC_LOG_FILE"
                );
            }
            canonical.clone()
        }
        (Some(value), None) | (None, Some(value)) => value.clone(),
        (None, None) => default.to_string(),
    }
}

/// Store the total transfer size parsed from an rsync log file.
///
/// Extracts the size from `log_file` and writes it to `data_size` when
/// non-empty. A parse failure (malformed or absent stats block) is
/// silently treated as "no size available" — callers use this for
/// informational reporting only, never for control flow.
pub(crate) async fn store_rsync_data_size(data_size: &Mutex<Option<String>>, log_file: &str) {
    let size = hustsync_internal::util::extract_size_from_rsync_log(log_file).unwrap_or_default();
    if !size.is_empty() {
        *data_size.lock().await = Some(size);
    }
}

/// Generate the 10 boilerplate `MirrorProvider` getter methods that every
/// provider delegates to `self.config.common`.
///
/// Usage:
/// ```ignore
/// impl_provider_getters!(MyProvider, ProviderType::MyVariant);
/// ```
///
/// The macro must be invoked inside an `impl MirrorProvider for $ty` block or
/// as a standalone item — it only generates the listed methods so that each
/// provider can still implement `run()`, `terminate()`, and `data_size()`
/// manually.
macro_rules! impl_provider_getters {
    (@common) => {
        fn name(&self) -> &str {
            &self.config.common.name
        }

        fn upstream(&self) -> &str {
            &self.config.common.upstream_url
        }

        fn interval(&self) -> ::std::time::Duration {
            self.config.common.interval
        }

        fn retry(&self) -> u32 {
            self.config.common.retry
        }

        fn timeout(&self) -> ::std::time::Duration {
            self.config.common.timeout
        }

        fn working_dir(&self) -> &::std::path::Path {
            ::std::path::Path::new(&self.config.common.working_dir)
        }

        fn log_dir(&self) -> &::std::path::Path {
            ::std::path::Path::new(&self.config.common.log_dir)
        }

        fn log_file(&self) -> &::std::path::Path {
            ::std::path::Path::new(&self.config.common.log_file)
        }

        fn is_master(&self) -> bool {
            self.config.common.is_master
        }
    };
    ($ty:ty, field $f:ident) => {
        fn provider_type(&self) -> $crate::provider::ProviderType {
            self.$f
        }

        $crate::provider::impl_provider_getters!(@common);
    };
    ($ty:ty, $variant:expr) => {
        fn provider_type(&self) -> $crate::provider::ProviderType {
            $variant
        }

        $crate::provider::impl_provider_getters!(@common);
    };
}

pub(crate) use impl_provider_getters;

pub(crate) struct PgidGuard<'a>(pub &'a AtomicU32);

impl Drop for PgidGuard<'_> {
    fn drop(&mut self) {
        self.0.store(0, Ordering::Release);
    }
}

/// Checks cancellation before spawning and cleans up runner resources if spawn or cancel fails.
pub(crate) async fn spawn_checked(
    cmd: &mut PreparedCommand,
    cancel: &CancellationToken,
    common: &CommonProviderConfig,
) -> Result<SpawnedChild, ProviderError> {
    if cancel.is_cancelled() {
        let _ = common.runner.finish_after_cancel(&common.name).await;
        return Err(ProviderError::Terminated);
    }
    match common.spawn(cmd).await {
        Ok(child) => Ok(child),
        Err(err) => {
            let _ = common.runner.finish(&common.name).await;
            Err(ProviderError::Io(err))
        }
    }
}

async fn finish_after_cancel_logged_with(
    common: &CommonProviderConfig,
    docker_bin: &Path,
    timeouts: runner::DockerTimeouts,
) -> bool {
    match common
        .runner
        .finish_with(&common.name, docker_bin, timeouts, true)
        .await
    {
        Ok(oom) => oom,
        Err(finish_err) => {
            tracing::error!("{}: runner cleanup failed: {finish_err}", common.name);
            false
        }
    }
}

async fn stop_and_reap_child_with(
    child: &mut SpawnedChild,
    err: ProviderError,
    pgid: &AtomicU32,
    common: &CommonProviderConfig,
    docker_bin: &Path,
    timeouts: runner::DockerTimeouts,
) -> ProviderError {
    tracing::warn!("{}: {err}", common.name);
    #[cfg(unix)]
    {
        let (_, waited) = tokio::join!(
            common
                .runner
                .stop_with(&common.name, pgid, docker_bin, timeouts),
            tokio::time::timeout(Duration::from_secs(3), child.wait())
        );
        if waited.is_err() {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
    }
    #[cfg(not(unix))]
    {
        #[cfg(windows)]
        let killed_direct = child
            .job
            .as_ref()
            .is_some_and(crate::cgroup::KillOnDropJob::terminate);
        #[cfg(not(windows))]
        let killed_direct = false;
        if !killed_direct {
            common
                .runner
                .stop_with(&common.name, pgid, docker_bin, timeouts)
                .await;
            let _ = child.start_kill();
        }
        let _ = child.wait().await;
    }
    pgid.store(0, Ordering::Release);
    let oom = finish_after_cancel_logged_with(common, docker_bin, timeouts).await;
    if oom && matches!(err, ProviderError::Timeout(_)) {
        ProviderError::OutOfMemory
    } else {
        err
    }
}

/// Waits for `child`, stopping it on cancel or timeout; `Duration::ZERO` disables the timeout.
pub(crate) async fn run_child_with_cancellation(
    child: &mut SpawnedChild,
    timeout: Duration,
    cancel: &CancellationToken,
    pgid: &AtomicU32,
    common: &CommonProviderConfig,
) -> Result<std::process::ExitStatus, ProviderError> {
    let docker_bin = if matches!(common.runner, runner::Runner::Docker(_)) {
        runner::resolve_docker_bin()
    } else {
        std::path::PathBuf::new()
    };
    run_child_with_cancellation_with(
        child,
        timeout,
        cancel,
        pgid,
        common,
        &docker_bin,
        runner::DEFAULT_DOCKER_TIMEOUTS,
    )
    .await
}

async fn handle_child_exit_with(
    res: std::io::Result<std::process::ExitStatus>,
    cancel: &CancellationToken,
    pgid: &AtomicU32,
    common: &CommonProviderConfig,
    docker_bin: &Path,
    timeouts: runner::DockerTimeouts,
) -> Result<std::process::ExitStatus, ProviderError> {
    pgid.store(0, Ordering::Release);
    if cancel.is_cancelled() {
        finish_after_cancel_logged_with(common, docker_bin, timeouts).await;
        return Err(ProviderError::Terminated);
    }
    let oom = common
        .runner
        .finish_with(&common.name, docker_bin, timeouts, false)
        .await?;
    match res {
        Ok(_) if oom => Err(ProviderError::OutOfMemory),
        res => res.map_err(ProviderError::Io),
    }
}

pub(crate) async fn run_child_with_cancellation_with(
    child: &mut SpawnedChild,
    timeout: Duration,
    cancel: &CancellationToken,
    pgid: &AtomicU32,
    common: &CommonProviderConfig,
    docker_bin: &Path,
    timeouts: runner::DockerTimeouts,
) -> Result<std::process::ExitStatus, ProviderError> {
    let limit = async {
        if timeout.is_zero() {
            std::future::pending().await
        } else {
            tokio::time::sleep(timeout).await
        }
    };
    let err = tokio::select! {
        biased;
        () = cancel.cancelled() => ProviderError::Terminated,
        res = child.wait() => {
            return handle_child_exit_with(res, cancel, pgid, common, docker_bin, timeouts).await;
        }
        () = limit => ProviderError::Timeout(timeout),
    };
    Err(stop_and_reap_child_with(child, err, pgid, common, docker_bin, timeouts).await)
}

/// Execution context passed into every `run()` call.
///
/// `cancel` is cancelled by JobActor on Stop, Disable, Restart and Halt; the
/// Provider then stops its child and returns `ProviderError::Terminated`.
///
/// `attempt` is the zero-based index supplied by JobActor (HookCtx uses one-based
/// attempts). It is diagnostic context, not a separate retry policy: the actor
/// owns the retry loop.
///
/// `env` contains hook-injected variables (e.g. the rotated
/// `HUSTSYNC_LOG_FILE` from the loglimit hook). Providers layer it on
/// top of their standard env vars so hook overrides win; TUNASYNC_* aliases
/// are accepted as fallback but HUSTSYNC_* wins on conflict.
#[derive(Debug, Clone, Default)]
pub struct RunContext {
    pub cancel: CancellationToken,
    pub attempt: u32,
    pub env: HashMap<String, String>,
}

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("execution failed (exit code {code}): {msg}")]
    Execution { code: i32, msg: String },
    #[error("timeout after {0:?}")]
    Timeout(Duration),
    #[error("regex: {0}")]
    Regex(#[from] regex::Error),
    #[error("already running")]
    AlreadyRunning,
    #[error("terminated by operator")]
    Terminated,
    #[error("killed by the OOM killer, memory_limit exceeded")]
    OutOfMemory,
    #[error("config: {0}")]
    Config(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderType {
    Command,
    Rsync,
    TwoStageRsync,
    Fpsync,
    Ftpsync,
    Lsyncd,
}

#[async_trait]
pub trait MirrorProvider: Send + Sync {
    /// Name of the mirror
    fn name(&self) -> &str;

    /// Upstream URL
    fn upstream(&self) -> &str;

    /// Type of the provider
    fn provider_type(&self) -> ProviderType;

    /// Interval between syncs
    fn interval(&self) -> Duration;

    /// Number of retries on failure
    fn retry(&self) -> u32;

    /// Max duration for a single sync attempt. Duration::ZERO means disabled.
    fn timeout(&self) -> Duration;

    /// The working directory for the job
    fn working_dir(&self) -> &Path;

    /// The directory where log files are written
    fn log_dir(&self) -> &Path;

    /// The path to the log file for this sync
    fn log_file(&self) -> &Path;

    /// Execute the sync process
    async fn run(&self, ctx: RunContext) -> Result<(), ProviderError>;

    /// Terminate the running process early. No-op if not running.
    async fn terminate(&self) -> Result<(), ProviderError>;

    /// Data size from last sync (if known/extracted)
    async fn data_size(&self) -> Option<String>;

    /// Is this a master mirror node?
    fn is_master(&self) -> bool;

    /// Whether the provider keeps running until stopped, like lsyncd.
    fn daemon(&self) -> bool {
        false
    }
}

/// Construct a concrete provider from a `MirrorConfig` + the worker's
/// global config. Dispatches on the `provider` field:
///
/// - `"rsync"` (default) → `RsyncProvider`
/// - `"command"`          → `CmdProvider`
/// - `"two-stage-rsync"`  → `TwoStageRsyncProvider`
/// - anything else        → `ProviderError::Config`
///
/// All per-mirror values that inherit from globals (retry timings,
/// log/mirror dirs) are resolved here so providers receive ready-to-use
/// absolute paths and durations.
pub fn build_provider(
    name: &str,
    m_cfg: &MirrorConfig,
    g_cfg: &WorkerConfig,
    cg: Option<&Arc<Cgroups>>,
) -> Result<Box<dyn MirrorProvider>, ProviderError> {
    let global = g_cfg.global.as_ref();

    let interval = m_cfg
        .retry
        .as_ref()
        .and_then(|r| r.interval)
        .or_else(|| global.and_then(|g| g.retry.as_ref().and_then(|r| r.interval)))
        .unwrap_or(120);

    let retry = m_cfg
        .retry
        .as_ref()
        .and_then(|r| r.retry)
        .or_else(|| global.and_then(|g| g.retry.as_ref().and_then(|r| r.retry)))
        .unwrap_or(2);

    let timeout = m_cfg
        .retry
        .as_ref()
        .and_then(|r| r.timeout)
        .or_else(|| global.and_then(|g| g.retry.as_ref().and_then(|r| r.timeout)))
        .unwrap_or(0);

    let log_dir_base = m_cfg
        .log_dir
        .as_deref()
        .or_else(|| global.and_then(|g| g.log_dir.as_deref()))
        .unwrap_or("/tmp/hustsync/log/{{.Name}}");
    let log_dir = format_path(log_dir_base, name);
    let log_file = format!("{}/latest.log", log_dir.trim_end_matches('/'));

    let mirror_dir = if let Some(ref explicit) = m_cfg.mirror_dir {
        // Per-mirror mirror_dir is set — use as-is (template-expanded).
        format_path(explicit, name)
    } else {
        // No per-mirror mirror_dir: Go joins global.mirror_dir / sub_dir / name.
        let base_raw = global
            .and_then(|g| g.mirror_dir.as_deref())
            .unwrap_or("/tmp/hustsync");
        let base = expand_tilde(base_raw);
        let sub = m_cfg.mirror_subdir.as_deref().unwrap_or("");
        let mut p = std::path::PathBuf::from(base);
        if !sub.is_empty() {
            p.push(sub);
        }
        p.push(name);
        p.to_string_lossy().into_owned()
    };

    let is_master = m_cfg.role.as_deref() != Some("slave");
    let p_type = m_cfg.provider.as_deref().unwrap_or("rsync");

    // Merge success exit code allowlists.  Order mirrors Go worker/provider.go:
    // global generic → per-mirror generic → global rsync-specific →
    // per-mirror rsync-specific.  Rsync-specific codes only apply to
    // rsync/two-stage-rsync; a non-rsync mirror that sets
    // rsync_success_exit_codes gets a warning and the codes are dropped.
    let success_exit_codes = {
        let mut codes: Vec<i32> = Vec::new();

        if let Some(gc) = global.and_then(|g| g.dangerous_global_success_exit_codes.as_ref()) {
            codes.extend(gc);
        }
        if let Some(mc) = m_cfg.success_exit_codes.as_ref() {
            codes.extend(mc);
        }

        let is_rsync_provider = matches!(p_type, "rsync" | "two-stage-rsync");
        if is_rsync_provider {
            if let Some(grc) =
                global.and_then(|g| g.dangerous_global_rsync_success_exit_codes.as_ref())
            {
                codes.extend(grc);
            }
            if let Some(mrc) = m_cfg.rsync_success_exit_codes.as_ref() {
                codes.extend(mrc);
            }
        } else if m_cfg.rsync_success_exit_codes.is_some() {
            tracing::warn!(
                "mirror {}: rsync_success_exit_codes is set but provider is '{}', ignoring",
                name,
                p_type
            );
        }

        // Deduplicate while preserving insertion order.
        let mut seen = std::collections::HashSet::new();
        codes.retain(|c| seen.insert(*c));
        codes
    };

    let runner = Runner::new(
        g_cfg.docker.as_ref(),
        cg,
        m_cfg,
        g_cfg.global.as_ref().and_then(|g| g.name.as_deref()),
    );
    let is_docker = matches!(runner, Runner::Docker(_));
    let (mirror_dir, log_dir, log_file) = if is_docker {
        (
            runner::absolutize(&mirror_dir),
            runner::absolutize(&log_dir),
            runner::absolutize(&log_file),
        )
    } else {
        (mirror_dir, log_dir, log_file)
    };
    let exclude_file = m_cfg
        .exclude_file
        .as_deref()
        .map(str::trim)
        .filter(|f| !f.is_empty())
        .map(|f| {
            let expanded = expand_tilde(f);
            if is_docker {
                runner::absolutize(&expanded)
            } else {
                expanded
            }
        });

    let common = CommonProviderConfig {
        name: name.to_string(),
        upstream_url: m_cfg.upstream.clone().unwrap_or_default(),
        working_dir: mirror_dir,
        log_dir,
        log_file,
        interval: Duration::from_secs(interval as u64 * 60),
        retry,
        timeout: Duration::from_secs(timeout as u64),
        env: m_cfg.env.clone().unwrap_or_default(),
        is_master,
        success_exit_codes,
        runner,
    };

    match p_type {
        "command" => {
            let cfg = CmdProviderConfig {
                command: m_cfg.command.clone().unwrap_or_default(),
                fail_on_match: m_cfg.fail_on_match.clone(),
                size_pattern: m_cfg.size_pattern.clone(),
                common,
            };
            Ok(Box::new(CmdProvider::new(cfg)?))
        }
        "rsync" => {
            let cfg = RsyncProviderConfig {
                command: m_cfg.command.clone().unwrap_or_else(|| "rsync".to_string()),
                username: m_cfg.username.clone(),
                password: m_cfg.password.clone(),
                exclude_file,
                rsync_options: m_cfg.rsync_options.clone().unwrap_or_default(),
                global_options: global
                    .and_then(|g| g.rsync_options.clone())
                    .unwrap_or_default(),
                rsync_override: m_cfg.rsync_override.clone(),
                rsync_override_only: m_cfg.rsync_override_only.unwrap_or(false),
                rsync_no_timeout: m_cfg.rsync_no_timeout.unwrap_or(false),
                rsync_timeout: m_cfg.rsync_timeout,
                use_ipv6: m_cfg.use_ipv6.unwrap_or(false),
                use_ipv4: m_cfg.use_ipv4.unwrap_or(false),
                common,
            };
            Ok(Box::new(RsyncProvider::new(cfg)?))
        }
        "two-stage-rsync" => {
            let cfg = TwoStageRsyncProviderConfig {
                command: m_cfg.command.clone().unwrap_or_else(|| "rsync".to_string()),
                stage1_profile: m_cfg
                    .stage1_profile
                    .clone()
                    .unwrap_or_else(|| "debian".to_string()),
                username: m_cfg.username.clone(),
                password: m_cfg.password.clone(),
                exclude_file,
                extra_options: m_cfg.rsync_options.clone().unwrap_or_default(),
                rsync_no_timeout: m_cfg.rsync_no_timeout.unwrap_or(false),
                rsync_timeout: m_cfg.rsync_timeout,
                use_ipv6: m_cfg.use_ipv6.unwrap_or(false),
                use_ipv4: m_cfg.use_ipv4.unwrap_or(false),
                common,
            };
            Ok(Box::new(TwoStageRsyncProvider::new(cfg)?))
        }
        "fpsync" | "lsyncd" => {
            let (tool, opts) = match p_type {
                "fpsync" => (Tool::Fpsync, &m_cfg.fpsync_options),
                _ => (Tool::Lsyncd, &m_cfg.lsyncd_options),
            };
            let bin = m_cfg.command.as_deref().unwrap_or(p_type);
            let abs_dir = runner::absolutize(&common.working_dir);
            let argv = tool.argv(
                bin,
                opts.as_deref().unwrap_or_default(),
                &common.upstream_url,
                &abs_dir,
            );
            let mut common = common;
            if tool.daemon() {
                common.timeout = Duration::ZERO;
            }
            let cfg = CmdProviderConfig {
                command: argv.join(" "),
                fail_on_match: m_cfg.fail_on_match.clone(),
                size_pattern: m_cfg.size_pattern.clone(),
                common,
            };
            Ok(Box::new(CmdProvider::with_argv(cfg, tool.into(), argv)?))
        }
        "ftpsync" => {
            let abs_log_dir = runner::absolutize(&common.log_dir);
            let abs_to = runner::absolutize(&common.working_dir);
            let home = Path::new(&abs_log_dir).join(".ftpsync");
            let archive = ftpsync::Archive {
                name,
                upstream: &common.upstream_url,
                to: &abs_to,
                log_dir: &abs_log_dir,
                user: m_cfg.username.as_deref(),
                extra: m_cfg.ftpsync_conf.as_deref().unwrap_or_default(),
            };
            archive.write_config(&home)?;
            let argv = archive.argv(m_cfg.command.as_deref().unwrap_or("ftpsync"));
            let mut common = common;
            common
                .env
                .insert("HOME".into(), home.to_string_lossy().into_owned());
            if let Some(pw) = &m_cfg.password {
                common.env.insert("RSYNC_PASSWORD".into(), pw.clone());
            }
            let cfg = CmdProviderConfig {
                command: argv.join(" "),
                fail_on_match: m_cfg.fail_on_match.clone(),
                size_pattern: m_cfg.size_pattern.clone(),
                common,
            };
            Ok(Box::new(CmdProvider::with_argv(
                cfg,
                ProviderType::Ftpsync,
                argv,
            )?))
        }
        _ => Err(ProviderError::Config(format!(
            "unknown provider type `{p_type}`"
        ))),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use runner::DockerTimeouts;
    use runner::tests::{FakeDocker, docker_runner};

    fn docker_common(name: &str) -> CommonProviderConfig {
        CommonProviderConfig {
            name: name.to_string(),
            upstream_url: "https://example.invalid/".to_string(),
            log_dir: "/tmp".to_string(),
            log_file: "/tmp/test.log".to_string(),
            working_dir: "/tmp".to_string(),
            interval: Duration::from_secs(60),
            retry: 1,
            timeout: Duration::from_secs(5),
            is_master: true,
            env: HashMap::new(),
            success_exit_codes: Vec::new(),
            runner: docker_runner(),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_child_with_cancellation_stops_and_finishes_docker_on_cancel()
    -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        fake.flag("active")?;
        let common = docker_common("m");
        let pgid = AtomicU32::new(0);
        let cancel = CancellationToken::new();
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(5),
            finish_deadline: Duration::from_secs(5),
            poll: Duration::from_millis(10),
        };

        let mut child = SpawnedChild::plain(
            tokio::process::Command::new("sleep")
                .arg("30")
                .kill_on_drop(true)
                .spawn()?,
        );
        cancel.cancel();
        let res = run_child_with_cancellation_with(
            &mut child,
            Duration::from_secs(5),
            &cancel,
            &pgid,
            &common,
            &fake.bin,
            timeouts,
        )
        .await;
        assert!(matches!(res, Err(ProviderError::Terminated)), "{res:?}");
        assert_eq!(pgid.load(Ordering::Acquire), 0);
        let calls = fake.take_calls();
        assert_eq!(calls.first().map(String::as_str), Some("stop"));
        assert!(calls.iter().any(|c| c == "ps"));
        assert_eq!(calls.last().map(String::as_str), Some("rm"));
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_child_with_cancellation_stops_and_finishes_docker_on_timeout()
    -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        fake.flag("active")?;
        let common = docker_common("m");
        let pgid = AtomicU32::new(0);
        let cancel = CancellationToken::new();
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(5),
            finish_deadline: Duration::from_secs(5),
            poll: Duration::from_millis(10),
        };

        let mut child = SpawnedChild::plain(
            tokio::process::Command::new("sleep")
                .arg("30")
                .kill_on_drop(true)
                .spawn()?,
        );
        let res = run_child_with_cancellation_with(
            &mut child,
            Duration::from_millis(40),
            &cancel,
            &pgid,
            &common,
            &fake.bin,
            timeouts,
        )
        .await;
        assert!(matches!(res, Err(ProviderError::Timeout(_))), "{res:?}");
        assert_eq!(pgid.load(Ordering::Acquire), 0);
        let calls = fake.take_calls();
        assert_eq!(calls.first().map(String::as_str), Some("stop"));
        assert!(calls.iter().any(|c| c == "ps"));
        assert_eq!(calls.last().map(String::as_str), Some("rm"));
        Ok(())
    }

    #[tokio::test]
    async fn handle_child_exit_forces_rm_when_cancelled() -> Result<(), Box<dyn std::error::Error>>
    {
        let fake = FakeDocker::new()?;
        fake.flag("active")?;
        let common = docker_common("m");
        let pgid = AtomicU32::new(42);
        let cancel = CancellationToken::new();
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(5),
            finish_deadline: Duration::from_secs(5),
            poll: Duration::from_millis(10),
        };

        let status = tokio::process::Command::new("true").status().await?;
        cancel.cancel();
        let res =
            handle_child_exit_with(Ok(status), &cancel, &pgid, &common, &fake.bin, timeouts).await;
        assert!(matches!(res, Err(ProviderError::Terminated)), "{res:?}");
        assert_eq!(pgid.load(Ordering::Acquire), 0);
        let calls = fake.take_calls();
        assert_eq!(calls.first().map(String::as_str), Some("ps"));
        assert_eq!(calls.last().map(String::as_str), Some("rm"));
        assert!(!calls.iter().any(|c| c == "stop"));
        Ok(())
    }
}

#[cfg(test)]
mod cygpath_tests {
    use super::{cygpath_with_prefix, parse_fstab_cygdrive};

    #[test]
    fn cygpath_rewrites_windows_paths() {
        for (from, to) in [
            (r"C:\mirrors\debian", "/c/mirrors/debian"),
            ("e:/srv/", "/e/srv/"),
            ("D:", "/d"),
            (r"\\nas\pub\x", "//nas/pub/x"),
            ("rsync://host/m/", "rsync://host/m/"),
            ("a::m/", "a::m/"),
            ("/srv/x", "/srv/x"),
        ] {
            assert_eq!(cygpath_with_prefix("", from), to, "{from}");
        }
        assert_eq!(
            cygpath_with_prefix("/cygdrive", r"C:\mirrors\debian"),
            "/cygdrive/c/mirrors/debian"
        );
    }

    #[test]
    fn parse_fstab_cygdrive_extracts_mount_prefix() {
        assert_eq!(
            parse_fstab_cygdrive("# comment\nnone / cygdrive binary,posix=0,noacl,user 0 0\n"),
            Some(String::new())
        );
        assert_eq!(
            parse_fstab_cygdrive("none /cygdrive cygdrive binary,posix=0,noacl,user 0 0\n"),
            Some("/cygdrive".to_owned())
        );
        assert_eq!(
            parse_fstab_cygdrive("# only comments\n\nC:/ /mnt ntfs binary 0 0\n"),
            None
        );
    }
}
