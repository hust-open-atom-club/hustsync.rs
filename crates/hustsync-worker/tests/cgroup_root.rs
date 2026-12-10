//! Jobs inside real cgroups; needs root: `sudo env HUSTSYNC_REQUIRE_ROOT=1 <test binary> --ignored --test-threads=1`.

#![cfg(target_os = "linux")]

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use hustsync_config_parser::{MemBytes, WorkerCgroupConfig};
use hustsync_worker::{
    cgroup::{Cgroups, Version},
    provider::{
        CommonProviderConfig, MirrorProvider, ProviderError, RunContext, Runner,
        cmd_provider::{CmdProvider, CmdProviderConfig},
    },
};
use tempfile::TempDir;

const BASE: &str = "/sys/fs/cgroup";

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A parent group of its own for one test, removed on drop.
struct Parent(PathBuf);

impl Drop for Parent {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.0);
    }
}

fn setup(group: &str) -> Res<Option<(Arc<Cgroups>, Parent)>> {
    if !nix::unistd::geteuid().is_root() {
        if std::env::var_os("HUSTSYNC_REQUIRE_ROOT").is_some() || std::env::var_os("CI").is_some() {
            return Err("root privileges required when HUSTSYNC_REQUIRE_ROOT or CI is set".into());
        }
        eprintln!("skipped: needs root");
        return Ok(None);
    }
    let v2 = Path::new(BASE).join("cgroup.controllers").exists();
    let dir = if v2 {
        let _ = std::fs::write(Path::new(BASE).join("cgroup.subtree_control"), "+memory");
        Path::new(BASE).join(group)
    } else {
        Path::new(BASE).join("memory").join(group)
    };
    std::fs::create_dir_all(&dir)?;
    let cfg = WorkerCgroupConfig {
        enable: Some(true),
        base_path: Some(BASE.into()),
        group: Some(group.into()),
    };
    let cg = Cgroups::init(&cfg)?;
    assert_eq!(cg.version() == Version::V2, v2);
    Ok(Some((Arc::new(cg), Parent(dir))))
}

fn parse_cgroup_dir(ver: Version, membership: &str) -> Option<PathBuf> {
    let base = match ver {
        Version::V2 => PathBuf::from(BASE),
        Version::V1 => Path::new(BASE).join("memory"),
    };
    let rel = membership.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let (id, ctrls, path) = (fields.next()?, fields.next()?, fields.next()?);
        match ver {
            Version::V2 => (id == "0" && ctrls.is_empty()).then_some(path),
            Version::V1 => ctrls.split(',').any(|c| c == "memory").then_some(path),
        }
    })?;
    Some(base.join(rel.trim_start_matches('/')))
}

fn child_dirs(parent: &Path) -> Res<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            dirs.push(entry.path());
        }
    }
    Ok(dirs)
}

fn provider(
    dir: &TempDir,
    name: &str,
    cmd: &str,
    cg: &Arc<Cgroups>,
    mem: Option<MemBytes>,
) -> Res<CmdProvider> {
    let path = |p: &str| dir.path().join(p).to_string_lossy().into_owned();
    Ok(CmdProvider::new(CmdProviderConfig {
        common: CommonProviderConfig {
            name: name.into(),
            upstream_url: String::new(),
            working_dir: path("data"),
            log_dir: path("log"),
            log_file: path("log/latest.log"),
            interval: Duration::from_secs(3600),
            retry: 1,
            timeout: Duration::from_secs(60),
            env: HashMap::new(),
            is_master: true,
            success_exit_codes: vec![],
            runner: Runner::Cgroup(Arc::clone(cg), mem),
        },
        command: cmd.into(),
        fail_on_match: None,
        size_pattern: None,
    })?)
}

#[tokio::test]
#[ignore = "needs root"]
async fn group_gets_limit_and_is_removed() -> Res {
    let Some((cg, _parent)) = setup("hustsync-test-limit")? else {
        return Ok(());
    };
    let dir = cg.create("probe", Some(MemBytes(64 << 20))).await?;
    let file = match cg.version() {
        Version::V2 => "memory.max",
        Version::V1 => "memory.limit_in_bytes",
    };
    let got = std::fs::read_to_string(dir.join(file))?;
    assert_eq!(got.trim(), "67108864");
    assert!(!cg.finish("probe").await?);
    assert!(!cg.finish("probe").await?);
    assert!(!dir.exists());

    // Non-page-aligned limits must succeed on both v2 (rounds down) and v1 (rounds up to match memsw).
    let unaligned = (64u64 << 20) + 1000;
    let dir2 = cg.create("unaligned", Some(MemBytes(unaligned))).await?;
    let got2: u64 = std::fs::read_to_string(dir2.join(file))?.trim().parse()?;
    assert!(
        got2.is_multiple_of(4096) && got2.abs_diff(unaligned) < 65536,
        "{got2}"
    );
    match cg.version() {
        Version::V2 => {
            let swap = dir2.join("memory.swap.max");
            if swap.exists() {
                assert_eq!(std::fs::read_to_string(&swap)?.trim(), "0");
            }
        }
        Version::V1 => {
            let memsw = dir2.join("memory.memsw.limit_in_bytes");
            if memsw.exists() {
                let got_sw: u64 = std::fs::read_to_string(&memsw)?.trim().parse()?;
                assert_eq!(got_sw, got2);
            }
        }
    }
    assert!(!cg.finish("unaligned").await?);
    assert!(!dir2.exists());

    // A second Cgroups instance without an active map entry can reap a leftover group by job name.
    let reaper = Cgroups::init(&WorkerCgroupConfig {
        enable: Some(true),
        base_path: Some(BASE.into()),
        group: Some("hustsync-test-limit".into()),
    })?;
    let stale = cg.create("reap", None).await?;
    assert!(stale.exists());
    assert!(!reaper.finish("reap").await?);
    assert!(!stale.exists());
    assert!(child_dirs(cg.parent())?.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "needs root"]
async fn exceeding_memory_limit_reports_oom() -> Res {
    let Some((cg, _parent)) = setup("hustsync-test-oom")? else {
        return Ok(());
    };
    let tmp = TempDir::new()?;
    let cg_file = tmp.path().join("cgroup");
    let cmd = format!(
        "sh -c 'cat /proc/self/cgroup > {}; exec tail /dev/zero'",
        cg_file.display()
    );
    let p = provider(&tmp, "hog", &cmd, &cg, Some(MemBytes(32 << 20)))?;
    let res = p.run(RunContext::default()).await;
    assert!(matches!(res, Err(ProviderError::OutOfMemory)), "{res:?}");
    let membership = std::fs::read_to_string(&cg_file)?;
    let actual_dir = parse_cgroup_dir(cg.version(), &membership).ok_or("missing cgroup path")?;
    assert_eq!(actual_dir.parent(), Some(cg.parent()), "{membership}");
    assert!(
        actual_dir
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("hog__")),
        "{actual_dir:?}"
    );
    assert!(!actual_dir.exists(), "{actual_dir:?} leaked");
    assert!(child_dirs(cg.parent())?.is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "needs root"]
async fn detached_children_are_killed() -> Res {
    let Some((cg, _parent)) = setup("hustsync-test-kill")? else {
        return Ok(());
    };
    let tmp = TempDir::new()?;
    let (pid_file, cg_file) = (tmp.path().join("pid"), tmp.path().join("cgroup"));
    let cmd = format!(
        "sh -c 'cat /proc/self/cgroup > {}; setsid sleep 300 & echo $! > {}'",
        cg_file.display(),
        pid_file.display()
    );
    let p = provider(&tmp, "daemon", &cmd, &cg, None)?;
    p.run(RunContext::default()).await?;

    let membership = std::fs::read_to_string(&cg_file)?;
    let actual_dir = parse_cgroup_dir(cg.version(), &membership).ok_or("missing cgroup path")?;
    assert_eq!(actual_dir.parent(), Some(cg.parent()), "{membership}");
    assert!(
        actual_dir
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("daemon__")),
        "{actual_dir:?}"
    );
    let pid = std::fs::read_to_string(&pid_file)?;
    assert!(
        !Path::new("/proc").join(pid.trim()).exists(),
        "daemon {pid} survived"
    );
    assert!(!actual_dir.exists(), "{actual_dir:?} leaked");
    assert!(child_dirs(cg.parent())?.is_empty());
    Ok(())
}
