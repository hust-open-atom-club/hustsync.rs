//! Linux cgroups (v1 or v2), one per job: memory limit, leftover cleanup and OOM detection.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    io,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use hustsync_config_parser::{MemBytes, WorkerCgroupConfig};
use tokio::{fs, process::Command};

/// Where the worker moves itself in implicit mode, so its parent group can hold children.
const OWN: &str = "__worker";

/// `ESRCH` on Linux: the process left before it could be moved.
const ESRCH: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V1,
    V2,
}

/// The parent group every job group is created under.
#[derive(Debug)]
pub struct Cgroups {
    ver: Version,
    parent: PathBuf,
    prefix: String,
    seq: AtomicU64,
    active: Mutex<HashMap<String, PathBuf>>,
}

fn encode_segment(raw: &str) -> String {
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

fn worker_prefix(worker_name: &str) -> String {
    if worker_name.is_empty() {
        String::new()
    } else {
        format!("{}__", encode_segment(worker_name))
    }
}

fn job_prefix(worker_prefix: &str, name: &str) -> String {
    format!("{worker_prefix}{}__", encode_segment(name))
}

fn is_job_dir(entry_name: &str, prefix: &str) -> bool {
    entry_name
        .strip_prefix(prefix)
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

fn collect_stale_job_dirs(
    parent: &Path,
    prefix: &str,
    active_paths: &HashSet<PathBuf>,
) -> io::Result<Vec<PathBuf>> {
    let rd = match std::fs::read_dir(parent) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut stale = Vec::new();
    for entry in rd {
        let entry = entry?;
        if entry.file_type()?.is_dir()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|n| is_job_dir(n, prefix))
            && !active_paths.contains(&entry.path())
        {
            stale.push(entry.path());
        }
    }
    Ok(stale)
}

fn read_oom_kill(ver: Version, dir: &Path) -> bool {
    let file = match ver {
        Version::V2 => "memory.events",
        Version::V1 => "memory.oom_control",
    };
    std::fs::read_to_string(dir.join(file))
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse::<u64>().ok())
        })
        .is_some_and(|n| n > 0)
}

impl Cgroups {
    #[cfg(test)]
    pub(crate) fn stub(parent: PathBuf) -> Self {
        Self {
            ver: Version::V2,
            parent,
            prefix: String::new(),
            seq: AtomicU64::new(0),
            active: Mutex::new(HashMap::new()),
        }
    }

    /// Finds the parent group; an empty `group` means the worker's own group, as in tunasync.
    pub fn init(cfg: &WorkerCgroupConfig) -> io::Result<Self> {
        Self::init_for_worker(cfg, "")
    }

    /// Finds the parent group and scopes job subdirectories to `worker_name`, reaping any stale ones.
    pub fn init_for_worker(cfg: &WorkerCgroupConfig, worker_name: &str) -> io::Result<Self> {
        let base = Path::new(cfg.base_path.as_deref().unwrap_or("/sys/fs/cgroup"));
        let ver = if base.join("cgroup.controllers").exists() {
            Version::V2
        } else {
            Version::V1
        };
        let root = match ver {
            Version::V2 => base.to_path_buf(),
            Version::V1 => base.join("memory"),
        };
        let group = cfg.group.as_deref().unwrap_or_default().trim_matches('/');
        let implicit = group.is_empty();
        let rel = if implicit {
            own(ver)?
        } else {
            group.to_owned()
        };
        let cg = Self {
            ver,
            parent: root.join(rel.trim_start_matches('/')),
            prefix: worker_prefix(worker_name),
            seq: AtomicU64::new(0),
            active: Mutex::new(HashMap::new()),
        };
        if implicit && ver == Version::V2 {
            let me = i32::try_from(std::process::id()).unwrap_or(0);
            if pids(&cg.parent)?.into_iter().any(|p| p != me) {
                return Err(io::Error::other(format!(
                    "cgroup {} contains unrelated processes",
                    cg.parent.display()
                )));
            }
            if cg.parent != root {
                cg.move_self()?;
            } else if let Err(e) =
                std::fs::write(cg.parent.join("cgroup.subtree_control"), "+memory")
            {
                if e.raw_os_error() == Some(libc_ebusy()) {
                    cg.move_self()?;
                } else {
                    return Err(e);
                }
            }
        } else if !implicit && !pids(&cg.parent)?.is_empty() {
            return Err(io::Error::other(format!(
                "cgroup {} still has processes",
                cg.parent.display()
            )));
        }
        if !cg.prefix.is_empty() && cg.parent.exists() {
            for entry in std::fs::read_dir(&cg.parent)? {
                let entry = entry?;
                if entry.file_type()?.is_dir()
                    && entry
                        .file_name()
                        .to_str()
                        .is_some_and(|n| n.starts_with(&cg.prefix))
                {
                    clear_sync(&entry.path())?;
                }
            }
        }
        if ver == Version::V2 {
            std::fs::write(cg.parent.join("cgroup.subtree_control"), "+memory")?;
        }
        Ok(cg)
    }

    pub const fn version(&self) -> Version {
        self.ver
    }

    /// Directory of `name`'s group.
    pub fn dir(&self, name: &str) -> PathBuf {
        self.parent.join(name)
    }

    /// Creates `name`'s group with an optional hard memory limit (no swap), clearing stale groups first.
    pub async fn create(&self, name: &str, mem: Option<MemBytes>) -> io::Result<PathBuf> {
        validate_job_name(name)?;
        let prefix = job_prefix(&self.prefix, name);
        let active_paths: HashSet<PathBuf> = self
            .active
            .lock()
            .map(|map| map.values().cloned().collect())
            .unwrap_or_default();
        let stale = collect_stale_job_dirs(&self.parent, &prefix, &active_paths)?;
        for path in stale {
            clear(&path).await?;
        }
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let dir = self.parent.join(format!("{prefix}{seq}"));
        if fs::try_exists(&dir).await? {
            clear(&dir).await?;
        }
        fs::create_dir(&dir).await?;
        if let Some(m) = mem {
            let (limit, swap, cap) = match self.ver {
                Version::V2 => ("memory.max", "memory.swap.max", "0".to_owned()),
                Version::V1 => (
                    "memory.limit_in_bytes",
                    "memory.memsw.limit_in_bytes",
                    m.0.to_string(),
                ),
            };
            if let Err(e) = fs::write(dir.join(limit), m.0.to_string()).await {
                let _ = clear(&dir).await;
                return Err(e);
            }
            if fs::try_exists(dir.join(swap)).await? {
                if let Err(e) = fs::write(dir.join(swap), cap).await {
                    let _ = clear(&dir).await;
                    return Err(e);
                }
            } else if has_active_swap() {
                let _ = clear(&dir).await;
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("{swap} unavailable while host swap is active"),
                ));
            }
        }
        if let Ok(mut map) = self.active.lock() {
            map.insert(name.to_owned(), dir.clone());
        }
        Ok(dir)
    }

    /// Creates `name`'s group and makes `cmd` join it before exec.
    pub async fn enter(
        &self,
        name: &str,
        mem: Option<MemBytes>,
        cmd: &mut Command,
    ) -> io::Result<()> {
        attach(cmd, &self.create(name, mem).await?)
    }

    /// Nothing to do once spawned: the child joined its group before exec.
    pub const fn adopt(&self, _name: &str, _child: &tokio::process::Child) -> io::Result<()> {
        Ok(())
    }

    /// Leftovers are killed by `finish`, after the job's own process group got its SIGTERM.
    pub const fn kill(&self, _name: &str) {}

    /// Kills what is left in `name`'s group and removes it; returns whether the OOM killer fired.
    pub async fn finish(&self, name: &str) -> io::Result<bool> {
        let dir = self
            .active
            .lock()
            .ok()
            .and_then(|mut map| map.remove(name))
            .unwrap_or_else(|| self.dir(name));
        if !fs::try_exists(&dir).await? {
            return Ok(false);
        }
        let oom = read_oom_kill(self.ver, &dir);
        clear(&dir).await?;
        Ok(oom)
    }

    /// Moves every process of the parent into `__worker`, since a v2 group with children must be empty.
    fn move_self(&self) -> io::Result<()> {
        let own = self.parent.join(OWN);
        if !own.exists() {
            std::fs::create_dir(&own)?;
        }
        loop {
            let left = pids(&self.parent)?;
            if left.is_empty() {
                return Ok(());
            }
            for pid in left {
                match std::fs::write(own.join("cgroup.procs"), pid.to_string()) {
                    Err(e) if e.raw_os_error() != Some(ESRCH) => return Err(e),
                    _ => {}
                }
            }
        }
    }
}

/// Moves the child into `dir` between fork and exec, so nothing it spawns escapes.
pub fn attach(cmd: &mut Command, dir: &Path) -> io::Result<()> {
    use nix::{
        fcntl::{OFlag, open},
        sys::stat::Mode,
        unistd::write,
    };
    use std::{ffi::CString, os::unix::ffi::OsStrExt};

    let procs = CString::new(dir.join("cgroup.procs").as_os_str().as_bytes())?;
    // SAFETY: the closure only calls open, write and close, all async-signal-safe.
    unsafe {
        cmd.pre_exec(move || {
            let fd = open(
                procs.as_c_str(),
                OFlag::O_WRONLY | OFlag::O_CLOEXEC,
                Mode::empty(),
            )?;
            write(&fd, b"0")?;
            Ok(())
        });
    }
    Ok(())
}

/// The worker's own group, from `/proc/self/cgroup`.
fn own(ver: Version) -> io::Result<String> {
    let text = std::fs::read_to_string("/proc/self/cgroup")?;
    text.lines()
        .find_map(|l| {
            let mut f = l.splitn(3, ':');
            let (id, ctrls, path) = (f.next()?, f.next()?, f.next()?);
            match ver {
                Version::V2 => (id == "0" && ctrls.is_empty()).then_some(path),
                Version::V1 => ctrls.split(',').any(|c| c == "memory").then_some(path),
            }
        })
        .map(str::to_owned)
        .ok_or_else(|| io::Error::other("worker cgroup not found in /proc/self/cgroup"))
}

fn pids(dir: &Path) -> io::Result<Vec<i32>> {
    Ok(std::fs::read_to_string(dir.join("cgroup.procs"))?
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect())
}

const fn libc_ebusy() -> i32 {
    16
}

fn validate_job_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name == OWN
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid cgroup job name `{name}`"),
        ));
    }
    Ok(())
}

fn swaps_active(text: &str) -> bool {
    text.lines().skip(1).any(|l| !l.trim().is_empty())
}

fn has_active_swap() -> bool {
    std::fs::read_to_string("/proc/swaps")
        .map(|s| swaps_active(&s))
        .unwrap_or(false)
}

fn clear_sync(dir: &Path) -> io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            clear_sync(&entry.path())?;
        }
    }
    let kill_file = dir.join("cgroup.kill");
    if kill_file.exists() {
        let _ = std::fs::write(&kill_file, "1");
    }
    for pause in [10, 1010, 2010] {
        let left = pids(dir)?;
        if left.is_empty() {
            break;
        }
        #[cfg(unix)]
        for pid in left {
            use nix::{
                sys::signal::{Signal, kill},
                unistd::Pid,
            };
            let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
        }
        std::thread::sleep(Duration::from_millis(pause));
    }
    std::fs::remove_dir(dir)
}

/// Recursively kills processes in `dir` and its child groups, then removes them.
fn clear(dir: &Path) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
    Box::pin(async move {
        let mut rd = fs::read_dir(dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            if entry.file_type().await?.is_dir() {
                clear(&entry.path()).await?;
            }
        }
        let kill_file = dir.join("cgroup.kill");
        if fs::try_exists(&kill_file).await? {
            let _ = fs::write(&kill_file, "1").await;
        }
        for pause in [10, 1010, 2010] {
            let left = pids(dir)?;
            if left.is_empty() {
                break;
            }
            #[cfg(unix)]
            for pid in left {
                use nix::{
                    sys::signal::{Signal, kill},
                    unistd::Pid,
                };
                let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
            }
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
        fs::remove_dir(dir).await
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_name_rejects_traversal_and_reserved() {
        for bad in ["", ".", "..", "__worker", "a/b", "a\\b", "a\0b"] {
            assert!(validate_job_name(bad).is_err(), "{bad:?}");
        }
        assert!(validate_job_name("archlinux").is_ok());
    }

    #[test]
    fn swaps_active_parses_proc_swaps() {
        assert!(!swaps_active(
            "Filename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n"
        ));
        assert!(swaps_active(
            "Filename\t\t\t\tType\t\tSize\t\tUsed\t\tPriority\n/swapfile\t\t\t\tfile\t\t2097148\t\t0\t\t-2\n"
        ));
    }

    #[test]
    fn job_prefix_disambiguates_hyphen_and_worker_boundaries() {
        let p1 = job_prefix(&worker_prefix("w1"), "debian");
        let p2 = job_prefix(&worker_prefix("w1"), "debian-security");
        let p3 = job_prefix(&worker_prefix("site-east"), "ubuntu");
        let p4 = job_prefix(&worker_prefix("site"), "east-ubuntu");
        let p5 = job_prefix(&worker_prefix("w1"), "debian__0");
        let p6 = job_prefix(&worker_prefix(""), "debian");
        let p7 = job_prefix(&worker_prefix(""), "debian-security");

        assert!(is_job_dir(&format!("{p1}0"), &p1));
        assert!(!is_job_dir(&format!("{p2}0"), &p1));
        assert!(!is_job_dir(&format!("{p5}0"), &p1));
        assert!(is_job_dir(&format!("{p4}0"), &p4));
        assert!(!is_job_dir(&format!("{p3}0"), &p4));
        assert!(is_job_dir(&format!("{p6}0"), &p6));
        assert!(!is_job_dir(&format!("{p7}0"), &p6));

        let all = [&p1, &p2, &p3, &p4, &p5, &p6, &p7];
        let uniq: HashSet<_> = all.into_iter().collect();
        assert_eq!(uniq.len(), all.len());
    }

    #[test]
    fn stale_dir_filter_excludes_active_siblings_and_non_dirs()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let parent = tmp.path();
        let prefix = worker_prefix("w1");
        let p_debian = job_prefix(&prefix, "debian");
        let p_sec = job_prefix(&prefix, "debian-security");

        let stale = parent.join(format!("{p_debian}99"));
        let active_cur = parent.join(format!("{p_debian}0"));
        let sibling = parent.join(format!("{p_sec}0"));
        let file_entry = parent.join(format!("{p_debian}1"));
        for d in [&stale, &active_cur, &sibling] {
            std::fs::create_dir_all(d)?;
        }
        std::fs::write(&file_entry, b"x")?;

        let active = HashSet::from([active_cur]);
        let got = collect_stale_job_dirs(parent, &p_debian, &active)?;
        assert_eq!(got, vec![stale]);
        Ok(())
    }

    #[tokio::test]
    async fn create_propagates_stale_cleanup_error_and_creates_scoped_dir()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let parent = tmp.path().to_path_buf();
        let prefix = worker_prefix("w1");
        let broken_stale = parent.join(format!("{}99", job_prefix(&prefix, "debian")));
        std::fs::create_dir_all(&broken_stale)?;

        let cg = Cgroups {
            ver: Version::V2,
            parent: parent.clone(),
            prefix,
            seq: AtomicU64::new(0),
            active: Mutex::new(HashMap::new()),
        };

        assert!(cg.create("debian", None).await.is_err());
        std::fs::remove_dir(&broken_stale)?;

        let dir = cg.create("debian", None).await?;
        assert_eq!(
            dir.file_name().and_then(|n| n.to_str()),
            Some("w1__debian__0")
        );
        assert!(dir.exists());
        Ok(())
    }

    #[test]
    fn read_oom_kill_checks_v1_and_v2_events() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        assert!(!read_oom_kill(Version::V2, tmp.path()));
        std::fs::write(tmp.path().join("memory.events"), "low 0\noom_kill 0\n")?;
        assert!(!read_oom_kill(Version::V2, tmp.path()));
        std::fs::write(tmp.path().join("memory.events"), "low 0\noom_kill 2\n")?;
        assert!(read_oom_kill(Version::V2, tmp.path()));
        std::fs::write(tmp.path().join("memory.oom_control"), "oom_kill 1\n")?;
        assert!(read_oom_kill(Version::V1, tmp.path()));
        Ok(())
    }
}
