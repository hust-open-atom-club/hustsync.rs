//! `exec_on_success` / `exec_on_failure` hook.
//!
//! Runs each configured command through the platform shell (`sh -c`, or `cmd /D /S /C` on Windows) with a standardised
//! env block using canonical `HUSTSYNC_*` variables plus legacy
//! `TUNASYNC_*` aliases with the same values. Non-zero exit from one
//! command is logged but does not abort the list; the next command still runs.
//!
//! Invariant: `HUSTSYNC_JOB_EXIT_STATUS` and its legacy
//! `TUNASYNC_JOB_EXIT_STATUS` alias are the literal strings `"success"` on the
//! success hook and `"failure"` on the fail hook. Do NOT change these spellings.

use std::time::Duration;

use async_trait::async_trait;
use std::collections::HashMap;
use tokio::process::Command;
use tokio::time::timeout;

use super::{HookCtx, HookError, JobHook};

/// Hard-coded 30s per-command budget. Operator-tunable timeouts and
/// per-status overrides are future extensions.
const EXEC_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(windows)]
const TASKKILL_TIMEOUT: Duration = Duration::from_secs(5);

const HOOK_ENV_SUFFIXES: &[&str] = &[
    "MIRROR_NAME",
    "WORKING_DIR",
    "UPSTREAM_URL",
    "LOG_DIR",
    "LOG_FILE",
    "JOB_EXIT_STATUS",
];

pub struct ExecPostHook {
    pub on_success: Vec<String>,
    pub on_failure: Vec<String>,
}

impl ExecPostHook {
    pub fn new(on_success: Vec<String>, on_failure: Vec<String>) -> Self {
        Self {
            on_success,
            on_failure,
        }
    }

    #[allow(clippy::cognitive_complexity)]
    async fn run_commands(&self, phase: &str, cmds: &[String], ctx: &HookCtx) {
        self.run_commands_with_timeout(phase, cmds, ctx, EXEC_TIMEOUT)
            .await;
    }

    #[allow(clippy::cognitive_complexity)]
    async fn run_commands_with_timeout(
        &self,
        phase: &str,
        cmds: &[String],
        ctx: &HookCtx,
        budget: Duration,
    ) {
        if cmds.is_empty() {
            return;
        }
        let env = build_env(ctx, phase);
        for cmd in cmds {
            let (mut child, job) = match spawn_shell(cmd, &env) {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(
                        "{} hook command `{}` failed to spawn: {} — continuing",
                        self.name(),
                        cmd,
                        e
                    );
                    continue;
                }
            };
            #[cfg(not(windows))]
            let _ = &job;
            match timeout(budget, child.wait()).await {
                Ok(Ok(status)) if status.success() => {}
                Ok(Ok(status)) => {
                    tracing::warn!(
                        "{} hook command `{}` exited with {} — continuing",
                        self.name(),
                        cmd,
                        status
                    );
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        "{} hook command `{}` wait failed: {} — continuing",
                        self.name(),
                        cmd,
                        e
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        "{} hook command `{}` exceeded {:?} — killing",
                        self.name(),
                        cmd,
                        budget
                    );
                    kill_hook_child(&mut child, job.as_ref()).await;
                }
            }
        }
    }
}

#[cfg(windows)]
type HookJob = crate::cgroup::KillOnDropJob;
#[cfg(not(windows))]
type HookJob = ();

fn spawn_shell(
    cmd: &str,
    env: &[(String, String)],
) -> std::io::Result<(tokio::process::Child, Option<HookJob>)> {
    #[cfg(windows)]
    let mut c = {
        let mut c = Command::new("cmd");
        // `/D` skips AutoRun; `/S /C` with an outer quote pair preserves inner quotes in `cmd`.
        c.args(["/D", "/S", "/C"]).raw_arg(format!("\"{cmd}\""));
        c.creation_flags(windows_sys::Win32::System::Threading::CREATE_SUSPENDED);
        c
    };
    #[cfg(not(windows))]
    let mut c = {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd);
        #[cfg(unix)]
        c.process_group(0);
        c
    };
    c.kill_on_drop(true);
    for (k, v) in env {
        c.env(k, v);
    }
    #[cfg(windows)]
    let mut child = c.spawn()?;
    #[cfg(not(windows))]
    let child = c.spawn()?;
    #[cfg(windows)]
    let job = {
        let job = crate::cgroup::KillOnDropJob::new()?;
        if let Err(e) = job.assign(&child) {
            let _ = child.start_kill();
            return Err(e);
        }
        if let Some(pid) = child.id()
            && let Err(e) = crate::cgroup::resume_process(pid)
        {
            let _ = job.terminate();
            let _ = child.start_kill();
            return Err(e);
        }
        Some(job)
    };
    #[cfg(not(windows))]
    let job: Option<HookJob> = None;
    Ok((child, job))
}

async fn kill_hook_child(child: &mut tokio::process::Child, job: Option<&HookJob>) {
    #[cfg(windows)]
    {
        let killed = job.is_some_and(crate::cgroup::KillOnDropJob::terminate);
        if !killed {
            if let Some(pid) = child.id() {
                crate::provider::runner::kill_process_tree(pid, TASKKILL_TIMEOUT).await;
            }
            let _ = child.start_kill();
        }
    }
    #[cfg(not(windows))]
    {
        let _ = job;
        #[cfg(unix)]
        if let Some(pid) = child.id()
            && let Ok(pgid) = i32::try_from(pid)
        {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(-pgid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        let _ = child.start_kill();
    }
    let _ = child.wait().await;
}

fn build_env(ctx: &HookCtx, phase: &str) -> Vec<(String, String)> {
    let status = match phase {
        "post_success" => "success",
        "post_fail" => "failure",
        _ => "",
    };
    let pairs = [
        ("MIRROR_NAME", ctx.mirror_name.clone()),
        (
            "WORKING_DIR",
            ctx.working_dir.to_string_lossy().into_owned(),
        ),
        ("UPSTREAM_URL", ctx.upstream_url.clone()),
        ("LOG_DIR", ctx.log_dir.to_string_lossy().into_owned()),
        ("LOG_FILE", ctx.log_file.to_string_lossy().into_owned()),
    ];
    let mut env = HashMap::new();
    for (key, val) in pairs {
        set_sync_env_pair(&mut env, key, val);
    }
    if !status.is_empty() {
        set_sync_env_pair(&mut env, "JOB_EXIT_STATUS", status.to_string());
    }
    // Propagate any hook-injected env from upstream (e.g. loglimit's
    // updated log_file). Later entries override earlier; HUSTSYNC_* wins if a
    // legacy TUNASYNC_* alias conflicts with it.
    apply_env_layer(&mut env, &ctx.env);
    env.into_iter().collect()
}

fn sync_env_keys(suffix: &str) -> (String, String) {
    (format!("HUSTSYNC_{suffix}"), format!("TUNASYNC_{suffix}"))
}

fn set_sync_env_pair(env: &mut HashMap<String, String>, suffix: &str, value: String) {
    let (canonical, legacy) = sync_env_keys(suffix);
    env.insert(canonical, value.clone());
    env.insert(legacy, value);
}

fn known_sync_suffix(key: &str) -> Option<&'static str> {
    let suffix = key
        .strip_prefix("HUSTSYNC_")
        .or_else(|| key.strip_prefix("TUNASYNC_"))?;
    HOOK_ENV_SUFFIXES
        .iter()
        .copied()
        .find(|candidate| *candidate == suffix)
}

fn apply_env_layer(env: &mut HashMap<String, String>, layer: &HashMap<String, String>) {
    for (key, value) in layer {
        if known_sync_suffix(key).is_none() {
            env.insert(key.clone(), value.clone());
        }
    }

    for suffix in HOOK_ENV_SUFFIXES {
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

#[async_trait]
impl JobHook for ExecPostHook {
    fn name(&self) -> &str {
        "exec_post"
    }

    async fn post_success(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        self.run_commands("post_success", &self.on_success, ctx)
            .await;
        Ok(())
    }

    async fn post_fail(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        self.run_commands("post_fail", &self.on_failure, ctx).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tempfile::TempDir;

    fn test_ctx(dir: &TempDir) -> HookCtx {
        HookCtx {
            mirror_name: "m".into(),
            working_dir: dir.path().to_path_buf(),
            upstream_url: String::new(),
            log_dir: dir.path().to_path_buf(),
            log_file: dir.path().join("latest.log"),
            attempt: 1,
            env: HashMap::new(),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_shell_group_and_continues() -> Result<(), Box<dyn std::error::Error>> {
        use nix::errno::Errno;
        use nix::sys::signal::kill;
        use nix::unistd::Pid;

        let dir = TempDir::new()?;
        let sh_pid = dir.path().join("sh.pid");
        let child_pid = dir.path().join("child.pid");
        let marker = dir.path().join("next.txt");
        let cmds = vec![
            format!(
                "echo $$ > '{}'; sleep 30 & echo $! > '{}'; wait",
                sh_pid.display(),
                child_pid.display()
            ),
            format!("echo next > '{}'", marker.display()),
        ];
        let hook = ExecPostHook::new(cmds.clone(), vec![]);
        let ctx = test_ctx(&dir);

        let start = Instant::now();
        hook.run_commands_with_timeout("post_success", &cmds, &ctx, Duration::from_millis(800))
            .await;

        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(std::fs::read_to_string(&marker)?.trim(), "next");

        for pid_file in [&sh_pid, &child_pid] {
            let pid: i32 = std::fs::read_to_string(pid_file)?.trim().parse()?;
            let mut dead = false;
            for _ in 0..50 {
                if matches!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH)) {
                    dead = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                dead,
                "process {pid} from {} survived timeout",
                pid_file.display()
            );
        }
        Ok(())
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn timeout_kills_process_tree_and_continues() -> Result<(), Box<dyn std::error::Error>> {
        const MARK: &str = "127.0.0.78";
        let dir = TempDir::new()?;
        let marker = dir.path().join("next.txt");
        let cmds = vec![
            format!("ping -n 60 {MARK}"),
            format!("echo next> \"{}\"", marker.display()),
        ];
        let hook = ExecPostHook::new(cmds.clone(), vec![]);
        let ctx = test_ctx(&dir);

        let start = Instant::now();
        hook.run_commands_with_timeout("post_success", &cmds, &ctx, Duration::from_millis(1200))
            .await;

        assert!(start.elapsed() < Duration::from_secs(10));
        assert_eq!(std::fs::read_to_string(&marker)?.trim(), "next");

        let query = format!(
            "@(Get-CimInstance Win32_Process -Filter \"Name='PING.EXE'\" | Where-Object CommandLine -match '{MARK}').Count"
        );
        let out = std::process::Command::new("powershell")
            .args(["-NoProfile", "-Command", &query])
            .output()?;
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "0");
        Ok(())
    }
}
