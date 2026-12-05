//! Starts and stops provider commands: on the host, inside a container or in a cgroup.

use std::{
    collections::BTreeMap,
    ffi::OsStr,
    io,
    path::PathBuf,
    sync::{Arc, atomic::AtomicU32},
    time::Duration,
};

use hustsync_config_parser::{MemBytes, MirrorConfig, WorkerDockerConfig};
use hustsync_internal::util::expand_tilde;
use tokio::process::Command;

use super::ProviderError;
use crate::cgroup::Cgroups;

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
        let image = m.docker_image.as_deref().filter(|i| !i.is_empty());
        let (Some(d), Some(image)) = (docker.filter(|d| d.enable == Some(true)), image) else {
            return cg.map_or(Self::Direct, |cg| {
                Self::Cgroup(Arc::clone(cg), m.memory_limit)
            });
        };
        let ro = m
            .exclude_file
            .as_deref()
            .map(expand_tilde)
            .map(|f| format!("{f}:{f}:ro"));
        Self::Docker(Docker {
            image: image.to_owned(),
            worker_scope: sanitize_scope(worker_name),
            volumes: d
                .volumes
                .iter()
                .chain(&m.docker_volumes)
                .flatten()
                .cloned()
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
        let Self::Docker(d) = self else {
            return Ok(());
        };
        let cname = d.container_name(name);
        let filter = exact_name_filter(&cname);
        let out = docker_checked(
            &["ps", "-a", "-q", "--filter", &filter],
            Duration::from_secs(5),
        )
        .await?;
        if !out.stdout.is_empty() {
            docker_checked(&["rm", "-f", &cname], Duration::from_secs(5)).await?;
        }
        Ok(())
    }

    /// Builds the command running `prog args` for `job`, creating its cgroup if any.
    pub async fn command(&self, prog: &str, args: &[String], job: Job<'_>) -> io::Result<Command> {
        let mut cmd = match self {
            Self::Docker(d) => {
                let mut cmd = Command::new(resolve_docker_bin());
                cmd.args(d.args(job)).arg(prog);
                cmd
            }
            _ => Command::new(prog),
        };
        cmd.args(args)
            .current_dir(job.dir)
            .envs(job.env)
            .stdin(std::process::Stdio::null());
        // A session of its own keeps the job off the worker's terminal, so shells like fpsync never stop on SIGTTOU.
        #[cfg(unix)]
        // SAFETY: setsid is async-signal-safe.
        unsafe {
            cmd.pre_exec(|| nix::unistd::setsid().map(drop).map_err(Into::into));
        }
        if let Self::Cgroup(cg, mem) = self {
            cg.enter(job.name, *mem, &mut cmd).await?;
        }
        Ok(cmd)
    }

    /// Hands a spawned child to its cgroup where it cannot join before exec.
    pub fn adopt(&self, name: &str, child: &tokio::process::Child) -> io::Result<()> {
        match self {
            Self::Cgroup(cg, _) => cg.adopt(name, child),
            _ => Ok(()),
        }
    }

    /// Stops the running job: `docker stop` or the cgroup first, then the process group.
    pub async fn stop(&self, name: &str, pgid: &AtomicU32) {
        match self {
            Self::Docker(d) => {
                let cname = d.container_name(name);
                if let Err(e) =
                    docker_checked(&["stop", "-t", "2", &cname], Duration::from_secs(5)).await
                {
                    tracing::warn!("{e}");
                    if let Err(rm_err) =
                        docker_checked(&["rm", "-f", &cname], Duration::from_secs(5)).await
                    {
                        tracing::warn!("{rm_err}");
                    }
                }
            }
            #[cfg(windows)]
            Self::Cgroup(cg, _) => cg.kill(name),
            _ => {}
        }
        #[cfg(unix)]
        super::terminate_pgid(pgid, name).await;
        #[cfg(windows)]
        kill_tree(pgid).await;
    }

    /// Cleans up after a run; returns whether the OOM killer fired.
    pub async fn finish(&self, name: &str) -> Result<bool, ProviderError> {
        match self {
            Self::Direct => Ok(false),
            Self::Docker(d) => {
                wait_removed(&d.container_name(name)).await?;
                Ok(false)
            }
            Self::Cgroup(cg, _) => cg.finish(name).await.map_err(ProviderError::Io),
        }
    }
}

pub fn uses_docker(docker: Option<&WorkerDockerConfig>, m: &MirrorConfig) -> bool {
    docker.is_some_and(|d| d.enable == Some(true))
        && m.docker_image.as_deref().is_some_and(|i| !i.is_empty())
}

/// Waits for `--rm` to remove the container so the next run can reuse its name.
async fn wait_removed(cname: &str) -> Result<(), ProviderError> {
    let filter = exact_name_filter(cname);
    let deadline = Duration::from_secs(10);
    let wait = tokio::time::timeout(deadline, async {
        loop {
            match docker_checked(
                &["ps", "-a", "--filter", &filter, "--format", "{{.Status}}"],
                Duration::from_secs(5),
            )
            .await
            {
                Ok(out) if out.stdout.is_empty() => return Ok(()),
                Ok(_) => {}
                Err(e) => tracing::warn!("docker ps probe for {cname} failed: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await;
    match wait {
        Ok(res) => res,
        Err(_) => Err(ProviderError::Execution {
            code: -1,
            msg: format!("container {cname} not removed within {deadline:?}"),
        }),
    }
}

impl Docker {
    pub fn container_name(&self, mirror: &str) -> String {
        container(&self.worker_scope, mirror)
    }

    /// `docker run` arguments up to the image, in tunasync's order.
    pub fn args(&self, job: Job<'_>) -> Vec<String> {
        let own = [job.log_dir, job.log_file, job.dir].map(|p| format!("{p}:{p}"));
        let mut args: Vec<String> = ["run", "--rm", "-a", "STDOUT", "-a", "STDERR", "--name"]
            .map(String::from)
            .into();
        args.extend([self.container_name(job.name), "-w".into(), job.dir.into()]);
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
        args.extend(job.env.keys().flat_map(|k| ["-e".into(), k.clone()]));
        if let Some(m) = self.memory {
            args.extend(["-m".into(), m.0.to_string()]);
        }
        args.extend(self.options.iter().cloned());
        args.push(self.image.clone());
        args
    }
}

/// Ends the process `pid` and everything it started; Windows has no process groups to signal.
#[cfg(windows)]
async fn kill_tree(pid: &AtomicU32) {
    let pid = pid.load(std::sync::atomic::Ordering::Acquire);
    if pid != 0 && pid != u32::MAX {
        let _ = Command::new("taskkill")
            .args(["/T", "/F", "/PID", &pid.to_string()])
            .output()
            .await;
    }
}

fn sanitize_scope(worker_name: Option<&str>) -> String {
    let s: String = worker_name
        .unwrap_or("default")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect();
    if s.is_empty() {
        "default".to_owned()
    } else {
        s
    }
}

/// Container name for `mirror` owned by `scope`.
pub fn container(scope: &str, name: &str) -> String {
    format!("hustsync-job-{scope}-{name}")
}

fn resolve_docker_bin() -> PathBuf {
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

async fn docker_checked(
    args: &[&str],
    deadline: Duration,
) -> Result<std::process::Output, ProviderError> {
    let mut cmd = docker(args);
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

fn docker<I: IntoIterator<Item = S>, S: AsRef<OsStr>>(args: I) -> Command {
    let mut cmd = Command::new(resolve_docker_bin());
    cmd.args(args).kill_on_drop(true);
    cmd
}

#[cfg(test)]
mod tests {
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
    }

    #[test]
    fn docker_args_follow_tunasync_order() {
        let env = BTreeMap::from([("B".into(), "2".into()), ("A".into(), "1".into())]);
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
            "hustsync-job-w1-m",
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
                "-e",
                "A",
                "-e",
                "B",
                "-m",
                "268435456",
                "--entrypoint=",
                "alpine:3.23",
            ]
            .map(String::from),
        );
        assert_eq!(d.args(job), want);
    }

    #[test]
    fn exact_filter_escapes_and_anchors_leading_slash() {
        assert_eq!(
            exact_name_filter("hustsync-job-arch.1+test"),
            r"name=^/hustsync-job-arch\.1\+test$"
        );
    }
}
