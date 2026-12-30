//! Starts and stops provider commands, on the host or inside a container.

#[cfg(windows)]
use std::process::Stdio;
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    io::Write as _,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicU32},
    time::Duration,
};

use hustsync_config_parser::{MemBytes, MirrorConfig, WorkerDockerConfig};
use hustsync_internal::util::expand_tilde;
use tokio::process::Command;

use super::ProviderError;
use crate::cgroup::Cgroups;

#[derive(Debug, Clone, Copy)]
pub(crate) struct DockerTimeouts {
    pub(crate) cmd: Duration,
    pub(crate) finish_deadline: Duration,
    pub(crate) poll: Duration,
}

pub(crate) const DEFAULT_DOCKER_TIMEOUTS: DockerTimeouts = DockerTimeouts {
    cmd: Duration::from_secs(5),
    finish_deadline: Duration::from_secs(10),
    poll: Duration::from_secs(1),
};

/// Built command paired with the temporary `--env-file` kept alive until execution completes.
pub struct PreparedCommand {
    pub cmd: Command,
    _env_file: Option<tempfile::TempPath>,
}

impl Deref for PreparedCommand {
    type Target = Command;

    fn deref(&self) -> &Self::Target {
        &self.cmd
    }
}

impl DerefMut for PreparedCommand {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.cmd
    }
}

impl PreparedCommand {
    #[cfg(test)]
    pub(crate) fn env_file_path(&self) -> Option<&Path> {
        self._env_file.as_deref()
    }
}

/// How a provider's command is launched.
#[derive(Debug, Default)]
pub enum Runner {
    #[default]
    Direct,
    Docker(Docker),
    Cgroup(Arc<Cgroups>, Option<MemBytes>),
}

/// Container settings merged from `[docker]` and the mirror's `docker_*` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Docker {
    pub image: String,
    pub worker_scope: String,
    pub volumes: Vec<String>,
    pub options: Vec<String>,
    pub memory: Option<MemBytes>,
}

/// Paths and environment of one run.
#[derive(Debug, Clone, Copy)]
pub struct Job<'a> {
    pub name: &'a str,
    pub dir: &'a str,
    pub log_dir: &'a str,
    pub log_file: &'a str,
    pub env: &'a BTreeMap<String, String>,
}

impl Runner {
    /// Docker when enabled and the mirror sets `docker_image`, else a cgroup when enabled, else direct.
    pub fn new(
        docker: Option<&WorkerDockerConfig>,
        cg: Option<&Arc<Cgroups>>,
        m: &MirrorConfig,
        worker_name: Option<&str>,
    ) -> Self {
        let fallback = || {
            cg.map_or(Self::Direct, |cg| {
                Self::Cgroup(Arc::clone(cg), m.memory_limit)
            })
        };
        let (Some(d), Some(image)) = (docker, m.docker_image.as_deref()) else {
            return fallback();
        };
        if d.enable != Some(true) || image.trim().is_empty() {
            return fallback();
        }
        let ro = m
            .exclude_file
            .as_deref()
            .map(str::trim)
            .filter(|f| !f.is_empty())
            .map(|f| absolutize(&expand_tilde(f)))
            .map(|f| format!("{f}:{f}:ro"));
        Self::Docker(Docker {
            image: image.to_owned(),
            worker_scope: worker_name.unwrap_or("default").to_owned(),
            volumes: d
                .volumes
                .iter()
                .chain(&m.docker_volumes)
                .flatten()
                .map(|v| normalize_volume(v))
                .chain(ro)
                .collect(),
            options: d
                .options
                .iter()
                .chain(&m.docker_options)
                .flatten()
                .cloned()
                .collect(),
            memory: m.memory_limit,
        })
    }

    /// Prepares runtime resources before building the command, reclaiming any stale container.
    pub async fn prepare(&self, name: &str) -> Result<(), ProviderError> {
        self.prepare_with(name, &resolve_docker_bin(), DEFAULT_DOCKER_TIMEOUTS)
            .await
    }

    pub(crate) async fn prepare_with(
        &self,
        name: &str,
        docker_bin: &Path,
        timeouts: DockerTimeouts,
    ) -> Result<(), ProviderError> {
        let Self::Docker(d) = self else {
            return Ok(());
        };
        let cname = d.container_name(name);
        let filter = exact_name_filter(&cname);
        let out = docker_checked_bin(
            docker_bin,
            &["ps", "-a", "-q", "--filter", &filter],
            timeouts.cmd,
        )
        .await?;
        if !out.stdout.trim_ascii().is_empty() {
            docker_checked_bin(docker_bin, &["rm", "-f", &cname], timeouts.cmd).await?;
        }
        Ok(())
    }

    /// Builds the command running `prog args` for `job`.
    pub async fn command(
        &self,
        prog: &str,
        args: &[String],
        job: Job<'_>,
    ) -> Result<PreparedCommand, ProviderError> {
        let (mut cmd, env_file) = match self {
            Self::Direct => {
                let mut cmd = Command::new(prog);
                cmd.envs(job.env);
                (cmd, None)
            }
            Self::Docker(d) => {
                let env_file = write_env_file(job.env)?;
                let mut cmd = Command::new(resolve_docker_bin());
                cmd.args(d.args(job, env_file.as_deref())).arg(prog);
                (cmd, env_file)
            }
            Self::Cgroup(cg, mem) => {
                let mut cmd = Command::new(prog);
                cmd.envs(job.env);
                if let Err(err) = cg.enter(job.name, *mem, &mut cmd).await {
                    let _ = cg.finish(job.name).await;
                    return Err(ProviderError::Io(err));
                }
                (cmd, None)
            }
        };
        cmd.args(args)
            .current_dir(job.dir)
            .stdin(std::process::Stdio::null());
        // A session of its own keeps the job off the worker's terminal, so shells like fpsync never stop on SIGTTOU.
        #[cfg(unix)]
        // SAFETY: setsid is async-signal-safe.
        unsafe {
            cmd.pre_exec(|| nix::unistd::setsid().map(drop).map_err(Into::into));
        }
        Ok(PreparedCommand {
            cmd,
            _env_file: env_file,
        })
    }

    /// Hands a spawned child to its cgroup where it cannot join before exec.
    pub fn adopt(&self, name: &str, child: &tokio::process::Child) -> std::io::Result<()> {
        match self {
            Self::Cgroup(cg, _) => cg.adopt(name, child),
            _ => Ok(()),
        }
    }

    /// Stops the running job: `docker stop` or the cgroup first, then the process group.
    pub async fn stop(&self, name: &str, pgid: &AtomicU32) {
        self.stop_with(name, pgid, &resolve_docker_bin(), DEFAULT_DOCKER_TIMEOUTS)
            .await;
    }

    #[cfg_attr(not(any(unix, windows)), allow(unused_variables))]
    pub(crate) async fn stop_with(
        &self,
        name: &str,
        pgid: &AtomicU32,
        docker_bin: &Path,
        timeouts: DockerTimeouts,
    ) {
        #[cfg(windows)]
        let mut killed = false;
        match self {
            Self::Docker(d) => {
                let cname = d.container_name(name);
                if let Err(e) =
                    docker_checked_bin(docker_bin, &["stop", "-t", "2", &cname], timeouts.cmd).await
                {
                    tracing::warn!("{e}");
                    if let Err(rm_err) =
                        docker_checked_bin(docker_bin, &["rm", "-f", &cname], timeouts.cmd).await
                    {
                        tracing::warn!("{rm_err}");
                    }
                }
            }
            #[cfg(windows)]
            Self::Cgroup(cg, _) => killed = cg.kill(name),
            _ => {}
        }
        #[cfg(unix)]
        super::terminate_pgid(pgid, name).await;
        #[cfg(windows)]
        if !killed {
            kill_tree(pgid, timeouts.cmd).await;
        }
    }

    /// Cleans up after the child exits: waits for `--rm` on Docker, or kills leftovers and checks OOM on cgroup.
    pub async fn finish(&self, name: &str) -> Result<bool, ProviderError> {
        self.finish_with(name, &resolve_docker_bin(), DEFAULT_DOCKER_TIMEOUTS, false)
            .await
    }

    /// Cleans up after cancellation or timeout, forcing container removal if the container is still active.
    pub async fn finish_after_cancel(&self, name: &str) -> Result<bool, ProviderError> {
        self.finish_with(name, &resolve_docker_bin(), DEFAULT_DOCKER_TIMEOUTS, true)
            .await
    }

    pub(crate) async fn finish_with(
        &self,
        name: &str,
        docker_bin: &Path,
        timeouts: DockerTimeouts,
        force_active: bool,
    ) -> Result<bool, ProviderError> {
        let d = match self {
            Self::Direct => return Ok(false),
            Self::Cgroup(cg, _) => return cg.finish(name).await.map_err(ProviderError::Io),
            Self::Docker(d) => d,
        };
        let cname = d.container_name(name);
        let filter = exact_name_filter(&cname);
        if poll_container_exit(&cname, &filter, docker_bin, timeouts, force_active).await {
            return Ok(false);
        }
        tracing::warn!("container {cname} still present; forcing docker rm -f");
        if let Err(rm_err) =
            docker_checked_bin(docker_bin, &["rm", "-f", &cname], timeouts.cmd).await
        {
            if let Ok(out) = docker_checked_bin(
                docker_bin,
                &["ps", "-a", "-q", "--filter", &filter],
                timeouts.cmd,
            )
            .await
                && out.stdout.trim_ascii().is_empty()
            {
                return Ok(false);
            }
            return Err(rm_err);
        }
        Ok(false)
    }
}

impl Docker {
    pub fn container_name(&self, mirror: &str) -> String {
        container(&self.worker_scope, mirror)
    }

    /// `docker run` arguments up to the image, in tunasync's order.
    pub fn args(&self, job: Job<'_>, env_file: Option<&Path>) -> Vec<String> {
        let log_dir = absolutize(job.log_dir);
        let log_file = absolutize(job.log_file);
        let work_dir = absolutize(job.dir);
        let own = [log_dir, log_file, work_dir.clone()].map(|p| format!("{p}:{p}"));
        let mut args: Vec<String> = ["run", "--rm", "-a", "STDOUT", "-a", "STDERR", "--name"]
            .map(String::from)
            .into();
        args.extend([self.container_name(job.name), "-w".into(), work_dir]);
        #[cfg(unix)]
        {
            use nix::unistd::{getgid, getuid};
            args.extend(["-u".into(), format!("{}:{}", getuid(), getgid())]);
        }
        args.extend(
            self.volumes
                .iter()
                .cloned()
                .chain(own)
                .flat_map(|v| ["-v".into(), v]),
        );
        if let Some(path) = env_file {
            args.extend(["--env-file".into(), path.to_string_lossy().into_owned()]);
        }
        args.extend(
            job.env
                .iter()
                .filter(|(k, v)| env_file.is_none() || !can_use_env_file(k, v))
                .flat_map(|(k, v)| ["-e".into(), format!("{k}={v}")]),
        );
        if let Some(m) = self.memory {
            args.extend(["-m".into(), m.0.to_string()]);
        }
        args.extend(self.options.iter().cloned());
        args.push(self.image.clone());
        args
    }
}

fn can_use_env_file(k: &str, v: &str) -> bool {
    !k.is_empty()
        && !k.starts_with('#')
        && !k.contains(['=', '\n', '\r'])
        && k.trim() == k
        && !v.contains(['\n', '\r'])
        && v.trim_end() == v
}

fn write_env_file(
    env: &BTreeMap<String, String>,
) -> Result<Option<tempfile::TempPath>, ProviderError> {
    if !env.iter().any(|(k, v)| can_use_env_file(k, v)) {
        return Ok(None);
    }
    let mut file = tempfile::Builder::new()
        .prefix("hustsync-env-")
        .suffix(".env")
        .tempfile()?;
    for (k, v) in env {
        if can_use_env_file(k, v) {
            writeln!(file, "{k}={v}")?;
        }
    }
    file.flush()?;
    Ok(Some(file.into_temp_path()))
}

fn encode_name_segment(raw: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.') {
            out.push(b as char);
        } else {
            let _ = write!(out, "_{b:02x}");
        }
    }
    out
}

/// Container name for `mirror` owned by `scope`.
pub fn container(scope: &str, name: &str) -> String {
    format!(
        "hustsync-job-{}__{}",
        encode_name_segment(scope),
        encode_name_segment(name),
    )
}

pub(crate) fn absolutize(path: &str) -> String {
    #[cfg(windows)]
    if path.starts_with('/') && !path.starts_with("//") {
        return path.to_owned();
    }
    let p = std::path::Path::new(path);
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| p.to_path_buf(), |cwd| cwd.join(p))
    };
    let comps: Vec<std::path::Component<'_>> = abs
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir))
        .collect();
    if comps.is_empty() {
        return abs.to_string_lossy().into_owned();
    }
    if comps
        .iter()
        .any(|c| matches!(c, std::path::Component::ParentDir))
        && let Some(resolved) = resolve_parent_dirs(&comps)
    {
        return resolved.to_string_lossy().into_owned();
    }
    let out: PathBuf = comps.iter().collect();
    out.to_string_lossy().into_owned()
}

fn resolve_parent_dirs(comps: &[std::path::Component<'_>]) -> Option<PathBuf> {
    let mut prefix_len = comps.len();
    while prefix_len > 0 {
        let candidate: PathBuf = comps[..prefix_len].iter().collect();
        if let Ok(canon) = std::fs::canonicalize(&candidate) {
            let mut out = strip_windows_verbatim(canon);
            for c in &comps[prefix_len..] {
                out.push(c.as_os_str());
            }
            return Some(out);
        }
        if matches!(
            comps[prefix_len - 1],
            std::path::Component::Normal(_) | std::path::Component::ParentDir
        ) {
            prefix_len -= 1;
        } else {
            break;
        }
    }
    None
}

#[cfg(windows)]
fn strip_windows_verbatim(path: PathBuf) -> PathBuf {
    let Some(s) = path.to_str() else {
        return path;
    };
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = s.strip_prefix(r"\\?\")
        && rest.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && rest.as_bytes().get(1) == Some(&b':')
    {
        return PathBuf::from(rest);
    }
    path
}

#[cfg(not(windows))]
fn strip_windows_verbatim(path: PathBuf) -> PathBuf {
    path
}

fn normalize_volume(spec: &str) -> String {
    let bytes = spec.as_bytes();
    let search_from = if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        2
    } else {
        0
    };
    let Some(offset) = spec[search_from..].find(':') else {
        return spec.to_owned();
    };
    let colon = search_from + offset;
    let src = &spec[..colon];
    let rest = &spec[colon..];
    if src.starts_with('~') || src.starts_with('.') || src.contains('/') || src.contains('\\') {
        format!("{}{rest}", absolutize(&expand_tilde(src)))
    } else {
        spec.to_owned()
    }
}

pub(crate) fn resolve_docker_bin() -> PathBuf {
    let bin = if cfg!(windows) {
        "docker.exe"
    } else {
        "docker"
    };
    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            let cand = dir.join(bin);
            if cand.is_file() {
                return cand;
            }
        }
    }
    PathBuf::from("docker")
}

async fn poll_container_exit(
    cname: &str,
    filter: &str,
    docker_bin: &Path,
    timeouts: DockerTimeouts,
    force_active: bool,
) -> bool {
    let wait = tokio::time::timeout(timeouts.finish_deadline, async {
        loop {
            match docker_checked_bin(
                docker_bin,
                &["ps", "-a", "--filter", filter, "--format", "{{.Status}}"],
                timeouts.cmd,
            )
            .await
            {
                Ok(out) => {
                    let body = String::from_utf8_lossy(&out.stdout);
                    if body.trim().is_empty() {
                        return true;
                    }
                    if force_active
                        && body
                            .lines()
                            .map(str::trim_start)
                            .any(|s| s.starts_with("Up") || s.starts_with("Created"))
                    {
                        return false;
                    }
                }
                Err(e) => tracing::warn!("docker ps probe for {cname} failed: {e}"),
            }
            tokio::time::sleep(timeouts.poll).await;
        }
    })
    .await;
    matches!(wait, Ok(true))
}

fn exact_name_filter(cname: &str) -> String {
    let mut escaped = String::with_capacity(cname.len() + 8);
    escaped.push_str("name=^/");
    for ch in cname.chars() {
        if matches!(
            ch,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped.push('$');
    escaped
}

async fn docker_checked_bin(
    docker_bin: &Path,
    args: &[&str],
    deadline: Duration,
) -> Result<std::process::Output, ProviderError> {
    let mut cmd = docker_bin_cmd(docker_bin, args);
    cmd.stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn()?;
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();
    let fut = async {
        use tokio::io::AsyncReadExt;
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();
        let out_fut = async {
            if let Some(ref mut s) = stdout {
                let _ = s.read_to_end(&mut out_buf).await;
            }
        };
        let err_fut = async {
            if let Some(ref mut s) = stderr {
                let _ = s.read_to_end(&mut err_buf).await;
            }
        };
        let (status, _, _) = tokio::join!(child.wait(), out_fut, err_fut);
        status.map(|status| std::process::Output {
            status,
            stdout: out_buf,
            stderr: err_buf,
        })
    };
    let out = match tokio::time::timeout(deadline, fut).await {
        Ok(res) => res?,
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(ProviderError::Execution {
                code: -1,
                msg: format!("docker {} timed out", args.first().copied().unwrap_or("")),
            });
        }
    };
    if !out.status.success() {
        return Err(ProviderError::Execution {
            code: out.status.code().unwrap_or(-1),
            msg: format!(
                "docker {} failed ({}): {}",
                args.first().copied().unwrap_or(""),
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        });
    }
    Ok(out)
}

fn docker_bin_cmd<I: IntoIterator<Item = S>, S: AsRef<OsStr>>(bin: &Path, args: I) -> Command {
    let mut cmd = Command::new(bin);
    cmd.args(args).kill_on_drop(true);
    cmd
}

#[cfg(windows)]
async fn kill_tree(pid: &AtomicU32, deadline: Duration) {
    let pid = pid.load(std::sync::atomic::Ordering::Acquire);
    kill_process_tree(pid, deadline).await;
}

/// Ends `pid` and its descendants with `taskkill /T /F`, timing out after `deadline`.
#[cfg(windows)]
pub(crate) async fn kill_process_tree(pid: u32, deadline: Duration) {
    kill_process_tree_with(Path::new("taskkill"), pid, deadline).await;
}

#[cfg(windows)]
async fn kill_process_tree_with(taskkill_bin: &Path, pid: u32, deadline: Duration) {
    if pid == 0 || pid == u32::MAX {
        return;
    }
    let mut cmd = Command::new(taskkill_bin);
    cmd.args(["/T", "/F", "/PID", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            tracing::warn!("taskkill spawn for pid {pid} failed: {err}");
            return;
        }
    };
    if tokio::time::timeout(deadline, child.wait()).await.is_err() {
        tracing::warn!("taskkill timed out after {deadline:?} for pid {pid}; killing");
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn mirror(image: Option<&str>) -> MirrorConfig {
        MirrorConfig {
            docker_image: image.map(Into::into),
            docker_volumes: Some(vec!["/m:/m".into()]),
            docker_options: Some(vec!["--net=host".into()]),
            exclude_file: Some("/etc/ex".into()),
            memory_limit: Some(MemBytes(1 << 30)),
            ..MirrorConfig::default()
        }
    }

    #[test]
    fn docker_needs_enable_and_image() {
        let on = WorkerDockerConfig {
            enable: Some(true),
            volumes: Some(vec!["/g:/g".into()]),
            options: Some(vec!["--init".into()]),
        };
        let off = WorkerDockerConfig {
            enable: Some(false),
            ..WorkerDockerConfig::default()
        };
        for (docker, image) in [
            (None, Some("img")),
            (Some(&off), Some("img")),
            (Some(&on), None),
            (Some(&on), Some("")),
        ] {
            assert!(matches!(
                Runner::new(docker, None, &mirror(image), None),
                Runner::Direct
            ));
        }
        let want = Docker {
            image: "img".into(),
            worker_scope: "w1".into(),
            volumes: vec!["/g:/g".into(), "/m:/m".into(), "/etc/ex:/etc/ex:ro".into()],
            options: vec!["--init".into(), "--net=host".into()],
            memory: Some(MemBytes(1 << 30)),
        };
        assert!(matches!(
            Runner::new(Some(&on), None, &mirror(Some("img")), Some("w1")),
            Runner::Docker(d) if d == want
        ));

        let cg = Arc::new(Cgroups::stub(PathBuf::from("/sys/fs/cgroup")));
        assert!(matches!(
            Runner::new(Some(&on), Some(&cg), &mirror(Some("img")), Some("w1")),
            Runner::Docker(_)
        ));
        assert!(matches!(
            Runner::new(Some(&on), Some(&cg), &mirror(None), Some("w1")),
            Runner::Cgroup(_, Some(MemBytes(m))) if m == (1 << 30)
        ));
        assert!(matches!(
            Runner::new(None, None, &mirror(None), Some("w1")),
            Runner::Direct
        ));
    }

    #[test]
    fn docker_args_follow_tunasync_order() {
        let env = BTreeMap::from([
            ("B".into(), "2".into()),
            ("A".into(), "1".into()),
            ("MULTI".into(), "line1\nline2".into()),
        ]);
        let job = Job {
            name: "m",
            dir: "/data/m",
            log_dir: "/log/m",
            log_file: "/log/m/m.log",
            env: &env,
        };
        let d = Docker {
            image: "alpine:3.23".into(),
            worker_scope: "w1".into(),
            volumes: vec!["/etc/x:/etc/x:ro".into()],
            options: vec!["--entrypoint=".into()],
            memory: Some(MemBytes(256 << 20)),
        };
        let mut want: Vec<String> = [
            "run",
            "--rm",
            "-a",
            "STDOUT",
            "-a",
            "STDERR",
            "--name",
            "hustsync-job-w1__m",
            "-w",
            "/data/m",
        ]
        .map(String::from)
        .into();
        #[cfg(unix)]
        want.extend([
            "-u".into(),
            format!("{}:{}", nix::unistd::getuid(), nix::unistd::getgid()),
        ]);
        want.extend(
            [
                "-v",
                "/etc/x:/etc/x:ro",
                "-v",
                "/log/m:/log/m",
                "-v",
                "/log/m/m.log:/log/m/m.log",
                "-v",
                "/data/m:/data/m",
                "--env-file",
                "/tmp/test.env",
                "-e",
                "MULTI=line1\nline2",
                "-m",
                "268435456",
                "--entrypoint=",
                "alpine:3.23",
            ]
            .map(String::from),
        );
        assert_eq!(d.args(job, Some(Path::new("/tmp/test.env"))), want);
        let plain = d.args(job, None);
        assert!(!plain.contains(&"--env-file".to_owned()));
        assert!(plain.contains(&"A=1".to_owned()));
        assert!(plain.contains(&"B=2".to_owned()));
    }

    #[tokio::test]
    async fn docker_command_isolates_mirror_env_from_client()
    -> Result<(), Box<dyn std::error::Error>> {
        let env = BTreeMap::from([
            ("DOCKER_HOST".into(), "tcp://127.0.0.1:2375".into()),
            ("DOCKER_CONTEXT".into(), "other".into()),
            ("RSYNC_PASSWORD".into(), "pw".into()),
            ("TOKEN".into(), "s3cret".into()),
            ("MULTI".into(), "a\nb".into()),
        ]);
        let dir = std::env::temp_dir().to_string_lossy().into_owned();
        let job = Job {
            name: "m",
            dir: &dir,
            log_dir: &dir,
            log_file: &dir,
            env: &env,
        };
        let d = Docker {
            image: "alpine:3.23".into(),
            worker_scope: "w1".into(),
            volumes: vec![],
            options: vec![],
            memory: None,
        };
        let docker_cmd = Runner::Docker(d).command("sh", &[], job).await?;
        let args: Vec<String> = docker_cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        for leaked in [
            "DOCKER_HOST=tcp://127.0.0.1:2375",
            "DOCKER_CONTEXT=other",
            "RSYNC_PASSWORD=pw",
            "TOKEN=s3cret",
        ] {
            assert!(!args.contains(&leaked.to_owned()), "arg leaked: {leaked}");
        }
        assert!(args.contains(&"MULTI=a\nb".to_owned()));
        let env_pos = args
            .iter()
            .position(|a| a == "--env-file")
            .ok_or("missing --env-file")?;
        let env_path = docker_cmd
            .env_file_path()
            .ok_or("missing backing env file")?
            .to_path_buf();
        assert_eq!(
            args.get(env_pos + 1),
            Some(&env_path.to_string_lossy().into_owned())
        );
        let file_body = std::fs::read_to_string(&env_path)?;
        assert!(file_body.contains("RSYNC_PASSWORD=pw\n"), "{file_body}");
        assert!(file_body.contains("TOKEN=s3cret\n"), "{file_body}");
        assert!(
            file_body.contains("DOCKER_HOST=tcp://127.0.0.1:2375\n"),
            "{file_body}"
        );
        assert!(!file_body.contains("MULTI="), "{file_body}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&env_path)?.permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let client_envs: Vec<String> = docker_cmd
            .as_std()
            .get_envs()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        for key in [
            "DOCKER_HOST",
            "DOCKER_CONTEXT",
            "RSYNC_PASSWORD",
            "TOKEN",
            "MULTI",
        ] {
            assert!(!client_envs.contains(&key.to_owned()), "env leaked: {key}");
        }
        drop(docker_cmd);
        assert!(!env_path.exists());

        let direct_job = Job {
            name: "m",
            dir: &dir,
            log_dir: &dir,
            log_file: &dir,
            env: &env,
        };
        let direct_cmd = Runner::Direct.command("sh", &[], direct_job).await?;
        let direct_envs: Vec<String> = direct_cmd
            .as_std()
            .get_envs()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        assert!(direct_envs.contains(&"DOCKER_HOST".to_owned()));
        assert!(direct_envs.contains(&"RSYNC_PASSWORD".to_owned()));
        assert!(direct_envs.contains(&"TOKEN".to_owned()));
        Ok(())
    }

    #[test]
    fn container_name_sanitizes_and_avoids_collisions() -> Result<(), &'static str> {
        assert_eq!(container("w1", "archlinux"), "hustsync-job-w1__archlinux");
        let pairs = [
            ("site-east", "ubuntu"),
            ("site", "east-ubuntu"),
            ("a_", "b"),
            ("a", "_b"),
            ("a", ""),
            ("", "a"),
            ("w/1", "foo/bar"),
            ("w/1", "foo-bar"),
            ("w_2f1", "foo-bar"),
            ("w/1", "foo:bar"),
            ("w/1", "foo bar"),
            ("", ""),
            ("w1", "镜像"),
        ];
        let names: Vec<String> = pairs.into_iter().map(|(w, m)| container(w, m)).collect();
        for n in &names {
            assert!(
                n.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
                    && n.chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.')),
                "invalid docker container name: {n}"
            );
        }
        let uniq: std::collections::HashSet<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(uniq.len(), names.len());

        let on = WorkerDockerConfig {
            enable: Some(true),
            volumes: None,
            options: None,
        };
        let m = mirror(Some("alpine:3.23"));
        let Runner::Docker(d1) = Runner::new(Some(&on), None, &m, Some("w/1")) else {
            return Err("expected Docker runner for d1");
        };
        let Runner::Docker(d2) = Runner::new(Some(&on), None, &m, Some("w_2f1")) else {
            return Err("expected Docker runner for d2");
        };
        assert_ne!(d1.container_name("m"), d2.container_name("m"));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn absolutize_preserves_symlink_parent_semantics() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let remote = tmp.path().join("remote");
        let target = remote.join("sub");
        let local = tmp.path().join("local");
        std::fs::create_dir_all(&target)?;
        std::fs::create_dir_all(&local)?;
        std::os::unix::fs::symlink(&target, local.join("link"))?;

        let canonical_remote = std::fs::canonicalize(&remote)?;
        let canonical_target = std::fs::canonicalize(&target)?;

        let raw_missing = local.join("link").join("..").join("mirror");
        assert_eq!(
            std::path::PathBuf::from(absolutize(&raw_missing.to_string_lossy())),
            canonical_remote.join("mirror")
        );

        std::fs::create_dir_all(remote.join("mirror"))?;
        assert_eq!(
            std::path::PathBuf::from(absolutize(&raw_missing.to_string_lossy())),
            canonical_remote.join("mirror")
        );

        let raw_nonexistent_mid = local.join("link").join("missing").join("..").join("mirror");
        assert_eq!(
            std::path::PathBuf::from(absolutize(&raw_nonexistent_mid.to_string_lossy())),
            canonical_target.join("missing").join("..").join("mirror")
        );
        Ok(())
    }

    #[test]
    fn docker_args_and_volumes_resolve_relative_paths() -> Result<(), &'static str> {
        let on = WorkerDockerConfig {
            enable: Some(true),
            volumes: Some(vec!["./scripts:/scripts:ro".into(), "myvol:/data".into()]),
            options: None,
        };
        let mut m = mirror(Some("alpine:3.23"));
        m.exclude_file = Some("".into());
        m.docker_volumes = Some(vec!["../cache:/cache".into()]);
        let Runner::Docker(d) = Runner::new(Some(&on), None, &m, Some("w1")) else {
            return Err("expected Docker runner");
        };
        assert_eq!(d.volumes[1], "myvol:/data");
        let scripts_src = d.volumes[0]
            .strip_suffix(":/scripts:ro")
            .ok_or("missing :/scripts:ro")?;
        let cache_src = d.volumes[2]
            .strip_suffix(":/cache")
            .ok_or("missing :/cache")?;
        assert!(std::path::Path::new(scripts_src).is_absolute());
        assert!(std::path::Path::new(cache_src).is_absolute());
        assert!(
            !d.volumes
                .iter()
                .any(|v| v.ends_with(":ro") && v.starts_with(':'))
        );

        let mut m2 = mirror(Some("alpine:3.23"));
        m2.exclude_file = Some("./ex.txt".into());
        let Runner::Docker(d2) = Runner::new(Some(&on), None, &m2, Some("w1")) else {
            return Err("expected Docker runner");
        };
        let ex_vol = d2.volumes.last().map(String::as_str).unwrap_or("");
        assert!(ex_vol.ends_with(":ro") && !ex_vol.starts_with("./"));

        let env = BTreeMap::new();
        let args = d.args(
            Job {
                name: "m",
                dir: "data/m",
                log_dir: "log/m",
                log_file: "log/m/latest.log",
                env: &env,
            },
            None,
        );
        let w_pos = args.iter().position(|a| a == "-w").unwrap_or(0);
        assert!(std::path::Path::new(&args[w_pos + 1]).is_absolute());
        Ok(())
    }

    #[test]
    fn exact_filter_escapes_and_anchors_leading_slash() {
        assert_eq!(
            exact_name_filter("hustsync-job-arch.1+test"),
            r"name=^/hustsync-job-arch\.1\+test$"
        );
    }

    pub(crate) struct FakeDocker {
        _dir: tempfile::TempDir,
        state: PathBuf,
        log: PathBuf,
        pub(crate) bin: PathBuf,
    }

    impl FakeDocker {
        pub(crate) fn new() -> Result<Self, Box<dyn std::error::Error>> {
            let dir = tempfile::TempDir::new()?;
            let state = dir.path().join("state");
            std::fs::create_dir_all(&state)?;
            let log = dir.path().join("calls.log");
            let bin = Self::write_script(dir.path(), &state, &log)?;
            Ok(Self {
                _dir: dir,
                state,
                log,
                bin,
            })
        }

        #[cfg(unix)]
        fn write_script(
            root: &Path,
            state: &Path,
            log: &Path,
        ) -> Result<PathBuf, Box<dyn std::error::Error>> {
            use std::os::unix::fs::PermissionsExt;
            let bin = root.join("fake-docker.sh");
            let body = format!(
                r#"#!/bin/sh
STATE='{state}'
LOG='{log}'
cmd="$1"
if [ "$cmd" = "warmup" ]; then
  exit 0
fi
echo "$cmd" >> "$LOG"
if [ -f "$STATE/hang_stop" ] && [ "$cmd" = "stop" ]; then
  : > "$STATE/stop_started"
  exec sleep 10
fi
if [ -f "$STATE/hang_prepare" ] && [ "$cmd" = "ps" ]; then
  : > "$STATE/prepare_started"
  exec sleep 10
fi
case "$cmd" in
  ps)
    if [ -f "$STATE/stale" ]; then
      echo "stale-id"
    elif [ -f "$STATE/step1" ]; then
      rm -f "$STATE/step1"
      echo "Exited 0"
    elif [ -f "$STATE/step2" ]; then
      rm -f "$STATE/step2"
      echo "Exited 0"
    elif [ -f "$STATE/stuck" ]; then
      echo "Exited 0"
    elif [ -f "$STATE/active" ]; then
      echo "Up 1 second"
    fi
    exit 0
    ;;
  stop)
    if [ -f "$STATE/fail_stop" ]; then
      echo "stop failed" >&2
      exit 1
    fi
    exit 0
    ;;
  rm)
    rm -f "$STATE/stale" "$STATE/stuck" "$STATE/active"
    exit 0
    ;;
esac
"#,
                state = state.display(),
                log = log.display(),
            );
            std::fs::write(&bin, body)?;
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755))?;
            Ok(bin)
        }

        #[cfg(windows)]
        fn write_script(
            root: &Path,
            state: &Path,
            log: &Path,
        ) -> Result<PathBuf, Box<dyn std::error::Error>> {
            let bin = root.join("fake-docker.cmd");
            let body = format!(
                r#"@echo off
set "STATE={state}"
set "LOG={log}"
echo %1>>"%LOG%"
if "%1"=="ps" (
  if exist "%STATE%\stale" (
    echo stale-id
  ) else if exist "%STATE%\step1" (
    del /q "%STATE%\step1" >nul 2>nul
    echo Exited 0
  ) else if exist "%STATE%\step2" (
    del /q "%STATE%\step2" >nul 2>nul
    echo Exited 0
  ) else if exist "%STATE%\stuck" (
    echo Exited 0
  ) else if exist "%STATE%\active" (
    echo Up 1 second
  )
  exit 0
)
if "%1"=="stop" (
  if exist "%STATE%\fail_stop" (
    echo stop failed 1>&2
    exit 1
  )
  exit 0
)
if "%1"=="rm" (
  del /q "%STATE%\stale" "%STATE%\stuck" "%STATE%\active" >nul 2>nul
  exit 0
)
exit 0
"#,
                state = state.display(),
                log = log.display(),
            );
            std::fs::write(&bin, body)?;
            Ok(bin)
        }

        pub(crate) fn flag(&self, name: &str) -> Result<(), std::io::Error> {
            std::fs::write(self.state.join(name), b"1")
        }

        #[cfg(unix)]
        async fn wait_flag(&self, name: &str) -> Result<(), &'static str> {
            let path = self.state.join(name);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            while !path.exists() {
                if tokio::time::Instant::now() >= deadline {
                    return Err("timed out waiting for fake-docker flag");
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        }

        pub(crate) fn take_calls(&self) -> Vec<String> {
            let text = std::fs::read_to_string(&self.log).unwrap_or_default();
            let _ = std::fs::remove_file(&self.log);
            text.lines().map(|l| l.trim().to_owned()).collect()
        }
    }

    pub(crate) fn docker_runner() -> Runner {
        Runner::Docker(Docker {
            image: "alpine:3.23".into(),
            worker_scope: "w1".into(),
            volumes: vec![],
            options: vec![],
            memory: None,
        })
    }

    #[tokio::test]
    async fn env_file_eligibility_boundaries() -> Result<(), Box<dyn std::error::Error>> {
        for (k, v) in [
            ("TOKEN", "s3cret"),
            ("EMPTY_VAL", ""),
            ("LEAD_SPACE", " value"),
        ] {
            assert!(can_use_env_file(k, v), "expected env-file for {k:?}={v:?}");
        }
        for (k, v) in [
            ("", "v"),
            ("#COMMENT", "v"),
            ("BAD=KEY", "v"),
            ("BAD\nKEY", "v"),
            ("BAD\rKEY", "v"),
            (" LEAD", "v"),
            ("TRAIL ", "v"),
            ("LF", "a\nb"),
            ("CR", "a\rb"),
            ("SPACE", "val "),
            ("TAB", "val\t"),
        ] {
            assert!(!can_use_env_file(k, v), "expected fallback for {k:?}={v:?}");
        }

        let dir = std::env::temp_dir().to_string_lossy().into_owned();
        let all_fallback = BTreeMap::from([
            ("CR".into(), "a\rb".into()),
            ("TRAIL_WS".into(), "secret ".into()),
            ("#HASH".into(), "1".into()),
            ("BAD=KEY".into(), "2".into()),
        ]);
        let job = Job {
            name: "m",
            dir: &dir,
            log_dir: &dir,
            log_file: &dir,
            env: &all_fallback,
        };
        let Runner::Docker(d) = docker_runner() else {
            return Err("expected docker runner".into());
        };
        let cmd = Runner::Docker(d).command("sh", &[], job).await?;
        assert!(cmd.env_file_path().is_none());
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(!args.contains(&"--env-file".to_owned()));
        for expected in ["CR=a\rb", "TRAIL_WS=secret ", "#HASH=1", "BAD=KEY=2"] {
            assert!(args.contains(&expected.to_owned()), "missing {expected}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn prepare_reclaims_stale_container_and_skips_when_absent()
    -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        let runner = docker_runner();
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(2),
            finish_deadline: Duration::from_millis(500),
            poll: Duration::from_millis(10),
        };

        runner.prepare_with("m", &fake.bin, timeouts).await?;
        assert_eq!(fake.take_calls(), vec!["ps"]);

        fake.flag("stale")?;
        runner.prepare_with("m", &fake.bin, timeouts).await?;
        assert_eq!(fake.take_calls(), vec!["ps", "rm"]);
        Ok(())
    }

    #[tokio::test]
    async fn stop_falls_back_to_rm_on_error() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        fake.flag("fail_stop")?;
        let runner = docker_runner();
        let pgid = AtomicU32::new(0);
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(2),
            finish_deadline: Duration::from_millis(500),
            poll: Duration::from_millis(10),
        };

        runner.stop_with("m", &pgid, &fake.bin, timeouts).await;
        assert_eq!(fake.take_calls(), vec!["stop", "rm"]);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_falls_back_to_rm_on_timeout() -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        let status = tokio::process::Command::new(&fake.bin)
            .arg("warmup")
            .status()
            .await?;
        assert!(status.success());
        fake.flag("hang_stop")?;
        let runner = docker_runner();
        let pgid = AtomicU32::new(0);
        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(1),
            finish_deadline: Duration::from_millis(500),
            poll: Duration::from_millis(10),
        };

        let start = std::time::Instant::now();
        runner.stop_with("m", &pgid, &fake.bin, timeouts).await;
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(fake.state.join("stop_started").exists());
        assert_eq!(fake.take_calls(), vec!["stop", "rm"]);
        Ok(())
    }

    #[tokio::test]
    async fn finish_polls_until_removed_and_forces_rm_on_timeout_or_active()
    -> Result<(), Box<dyn std::error::Error>> {
        let fake = FakeDocker::new()?;
        let runner = docker_runner();

        fake.flag("step1")?;
        fake.flag("step2")?;
        let poll_timeouts = DockerTimeouts {
            cmd: Duration::from_secs(2),
            finish_deadline: Duration::from_secs(2),
            poll: Duration::from_millis(10),
        };
        runner
            .finish_with("m", &fake.bin, poll_timeouts, false)
            .await?;
        assert_eq!(fake.take_calls(), vec!["ps", "ps", "ps"]);

        fake.flag("stuck")?;
        let short_timeouts = DockerTimeouts {
            cmd: Duration::from_secs(2),
            finish_deadline: Duration::from_millis(80),
            poll: Duration::from_millis(15),
        };
        runner
            .finish_with("m", &fake.bin, short_timeouts, false)
            .await?;
        let stuck_calls = fake.take_calls();
        assert!(stuck_calls.iter().any(|c| c == "rm"), "{stuck_calls:?}");

        fake.flag("active")?;
        let long_timeouts = DockerTimeouts {
            cmd: Duration::from_secs(2),
            finish_deadline: Duration::from_secs(5),
            poll: Duration::from_millis(20),
        };
        let start = std::time::Instant::now();
        runner
            .finish_with("m", &fake.bin, long_timeouts, true)
            .await?;
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(fake.take_calls(), vec!["ps", "rm"]);
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prepare_cancellable_aborts_in_flight_prepare() -> Result<(), Box<dyn std::error::Error>>
    {
        let fake = FakeDocker::new()?;
        fake.flag("hang_prepare")?;
        let runner = docker_runner();
        let cancel = tokio_util::sync::CancellationToken::new();
        let trigger = cancel.clone();
        let ready = async {
            fake.wait_flag("prepare_started").await?;
            trigger.cancel();
            Ok::<(), &'static str>(())
        };

        let timeouts = DockerTimeouts {
            cmd: Duration::from_secs(5),
            finish_deadline: Duration::from_millis(500),
            poll: Duration::from_millis(10),
        };
        let start = std::time::Instant::now();
        let (res, ready_res) = tokio::join!(
            crate::provider::prepare_cancellable_with(&runner, "m", &cancel, &fake.bin, timeouts),
            ready,
        );
        ready_res?;
        assert!(matches!(res, Err(ProviderError::Terminated)), "{res:?}");
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(fake.take_calls(), vec!["ps"]);
        Ok(())
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn kill_process_tree_bounds_stalled_taskkill() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::TempDir::new()?;
        let stub = dir.path().join("fake-taskkill.cmd");
        std::fs::write(&stub, "@echo off\r\n:loop\r\ngoto loop\r\n")?;

        let start = std::time::Instant::now();
        kill_process_tree_with(&stub, 12345, Duration::from_millis(150)).await;
        assert!(start.elapsed() < Duration::from_secs(3));
        Ok(())
    }
}
