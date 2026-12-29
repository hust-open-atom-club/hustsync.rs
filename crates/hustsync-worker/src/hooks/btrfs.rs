//! `[btrfs_snapshot]`: syncs into a Btrfs subvolume and, after each success, swaps
//! in a fresh snapshot of it, so whoever serves the snapshot never sees a sync half done.

use std::{
    ffi::CString,
    fs::File,
    io,
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, PermissionsExt},
        },
    },
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use nix::{
    libc,
    sys::statfs::{BTRFS_SUPER_MAGIC, statfs},
};

use super::{HookCtx, HookError, JobHook};

const HOOK_NAME: &str = "btrfs_snapshot";

pub struct BtrfsSnapshotHook {
    snapshot: PathBuf,
}

impl BtrfsSnapshotHook {
    pub fn new(snapshot: impl Into<PathBuf>) -> Self {
        Self {
            snapshot: snapshot.into(),
        }
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, HookError> + Send + 'static,
) -> Result<T, HookError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| HookError::io(HOOK_NAME, io::Error::other(e)))?
}

fn io_err(e: impl Into<io::Error>) -> HookError {
    HookError::io(HOOK_NAME, e.into())
}

#[async_trait]
impl JobHook for BtrfsSnapshotHook {
    fn name(&self) -> &str {
        HOOK_NAME
    }

    fn fail_on_post_success_error(&self) -> bool {
        true
    }

    async fn pre_job(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        let dir = ctx.working_dir.clone();
        blocking(move || match subvol::is_subvolume(&dir) {
            Ok(true) => Ok(()),
            Ok(false) => Err(HookError::config(
                HOOK_NAME,
                format!("{} exists but is not a Btrfs subvolume", dir.display()),
            )),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                    std::fs::create_dir_all(parent).map_err(io_err)?;
                }
                subvol::create(&dir).map_err(io_err)?;
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755))
                    .map_err(io_err)?;
                tracing::info!("created Btrfs subvolume {}", dir.display());
                Ok(())
            }
            Err(e) => Err(io_err(e)),
        })
        .await
    }

    async fn pre_exec(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        let dir = ctx.working_dir.clone();
        blocking(move || match subvol::is_subvolume(&dir) {
            Ok(true) => Ok(()),
            Ok(false) => Err(HookError::config(
                HOOK_NAME,
                format!("{} exists but is not a Btrfs subvolume", dir.display()),
            )),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Err(HookError::config(
                HOOK_NAME,
                format!("{} does not exist as a Btrfs subvolume", dir.display()),
            )),
            Err(e) => Err(io_err(e)),
        })
        .await
    }

    async fn post_success(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        let (dir, snap) = (ctx.working_dir.clone(), self.snapshot.clone());
        blocking(move || publish(&dir, &snap)).await
    }
}

fn canonicalize_existing_prefix(path: &Path) -> PathBuf {
    let mut tail = Vec::new();
    let mut cur = path;
    loop {
        if let Ok(canon) = std::fs::canonicalize(cur) {
            return tail
                .into_iter()
                .rev()
                .fold(canon, |acc, comp| acc.join(comp));
        }
        let Some(name) = cur.file_name() else {
            let cwd = std::env::current_dir().unwrap_or_default();
            return hustsync_config_parser::resolve_btrfs_path(path, &cwd);
        };
        tail.push(name);
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => {
                let cwd = std::env::current_dir().unwrap_or_default();
                return hustsync_config_parser::resolve_btrfs_path(path, &cwd);
            }
        }
    }
}

fn ensure_disjoint_working_dir(dir: &Path, snap: &Path, fresh: &Path) -> Result<(), HookError> {
    if hustsync_config_parser::btrfs_paths_overlap(dir, snap)
        || hustsync_config_parser::btrfs_paths_overlap(dir, fresh)
    {
        return Err(HookError::config(
            HOOK_NAME,
            format!(
                "working directory {} overlaps Btrfs snapshot {} or staging path {}",
                dir.display(),
                snap.display(),
                fresh.display()
            ),
        ));
    }
    Ok(())
}

/// Snapshots `dir` beside `snap`, then exchanges the two in one rename and drops the old one.
fn publish(dir: &Path, snap: &Path) -> Result<(), HookError> {
    if let Ok(canon_dir) = std::fs::canonicalize(dir) {
        let canon_snap = canonicalize_existing_prefix(snap);
        if let Some(canon_fresh) = hustsync_config_parser::btrfs_staging_path(&canon_snap) {
            ensure_disjoint_working_dir(&canon_dir, &canon_snap, &canon_fresh)?;
        }
    }
    publish_with(
        dir,
        snap,
        |src, dst| subvol::snapshot(src, dst).map_err(io_err),
        subvol::is_subvolume,
        |a, b| subvol::exchange(a, b).map_err(io_err),
        |src, dst| std::fs::rename(src, dst).map_err(io_err),
        |p| subvol::delete(p).map_err(io_err),
    )
}

fn publish_with<FSnap, FIsSub, FExch, FRen, FDel>(
    dir: &Path,
    snap: &Path,
    snapshot_fn: FSnap,
    is_subvol_fn: FIsSub,
    exchange_fn: FExch,
    rename_fn: FRen,
    delete_fn: FDel,
) -> Result<(), HookError>
where
    FSnap: FnOnce(&Path, &Path) -> Result<(), HookError>,
    FIsSub: Fn(&Path) -> io::Result<bool>,
    FExch: FnOnce(&Path, &Path) -> Result<(), HookError>,
    FRen: FnOnce(&Path, &Path) -> Result<(), HookError>,
    FDel: Fn(&Path) -> Result<(), HookError>,
{
    let fresh = hustsync_config_parser::btrfs_staging_path(snap).ok_or_else(|| {
        HookError::config(HOOK_NAME, format!("{} names no snapshot", snap.display()))
    })?;
    let cwd = std::env::current_dir().unwrap_or_default();
    let abs_dir = hustsync_config_parser::resolve_btrfs_path(dir, &cwd);
    let abs_snap = hustsync_config_parser::resolve_btrfs_path(snap, &cwd);
    let abs_fresh = hustsync_config_parser::resolve_btrfs_path(&fresh, &cwd);
    ensure_disjoint_working_dir(&abs_dir, &abs_snap, &abs_fresh)?;
    drop_if_subvolume_with(&fresh, &is_subvol_fn, &delete_fn)?;
    snapshot_fn(dir, &fresh)?;
    match is_subvol_fn(snap) {
        Ok(true) => {
            if let Err(e) = exchange_fn(&fresh, snap) {
                let _ = delete_fn(&fresh);
                return Err(e);
            }
            if let Err(e) = delete_fn(&fresh) {
                tracing::warn!(
                    "published Btrfs snapshot {} but failed to remove old snapshot {}: {}",
                    snap.display(),
                    fresh.display(),
                    e
                );
            }
        }
        Ok(false) => {
            if let Err(e) = delete_fn(&fresh) {
                tracing::warn!(
                    "failed to remove staging Btrfs snapshot {}: {}",
                    fresh.display(),
                    e
                );
            }
            return Err(HookError::config(
                HOOK_NAME,
                format!("{} exists but is not a Btrfs snapshot", snap.display()),
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if let Err(e) = rename_fn(&fresh, snap) {
                let _ = delete_fn(&fresh);
                return Err(e);
            }
        }
        Err(e) => {
            let _ = delete_fn(&fresh);
            return Err(io_err(e));
        }
    }
    tracing::info!("published Btrfs snapshot {}", snap.display());
    Ok(())
}

/// Clears a snapshot an interrupted run left behind.
fn drop_if_subvolume_with(
    path: &Path,
    is_subvol_fn: &impl Fn(&Path) -> io::Result<bool>,
    delete_fn: &impl Fn(&Path) -> Result<(), HookError>,
) -> Result<(), HookError> {
    match is_subvol_fn(path) {
        Ok(true) => delete_fn(path),
        Ok(false) => Err(HookError::config(
            HOOK_NAME,
            format!("{} is in the way of the next snapshot", path.display()),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err(e)),
    }
}

/// Subvolume calls through the kernel's Btrfs ioctls, so `btrfs-progs` need not be installed.
pub mod subvol {
    use super::*;

    /// `BTRFS_PATH_NAME_MAX + 1`, which makes `btrfs_ioctl_vol_args` 4096 bytes.
    const NAME_LEN: usize = 4088;

    #[repr(C)]
    pub(crate) struct VolArgs {
        fd: i64,
        name: [u8; NAME_LEN],
    }

    const _: () = assert!(size_of::<VolArgs>() == 4096);

    nix::ioctl_write_ptr!(snap_create, 0x94, 1, VolArgs);
    nix::ioctl_write_ptr!(subvol_create, 0x94, 14, VolArgs);
    nix::ioctl_write_ptr!(snap_destroy, 0x94, 15, VolArgs);

    pub(crate) fn args(name: &[u8], fd: i64) -> io::Result<VolArgs> {
        if name.is_empty()
            || name.len() >= NAME_LEN
            || name.contains(&b'/')
            || name.contains(&0)
            || name == b"."
            || name == b".."
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("bad subvolume name {:?}", String::from_utf8_lossy(name)),
            ));
        }
        let mut a = VolArgs {
            fd,
            name: [0; NAME_LEN],
        };
        a.name[..name.len()].copy_from_slice(name);
        Ok(a)
    }

    /// The directory holding `path`, opened, and the args naming `path` in it.
    fn at(path: &Path, fd: i64) -> io::Result<(File, VolArgs)> {
        let name = path.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} has no name", path.display()),
            )
        })?;
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        Ok((File::open(parent)?, args(name.as_bytes(), fd)?))
    }

    pub fn is_subvolume(path: &Path) -> io::Result<bool> {
        const FIRST_FREE_OBJECTID: u64 = 256;
        Ok(statfs(path)?.filesystem_type() == BTRFS_SUPER_MAGIC
            && std::fs::metadata(path)?.ino() == FIRST_FREE_OBJECTID)
    }

    pub fn create(path: &Path) -> io::Result<()> {
        let (dir, a) = at(path, 0)?;
        // SAFETY: `a` is a live, initialised `btrfs_ioctl_vol_args`; the kernel only reads it.
        unsafe { subvol_create(dir.as_raw_fd(), &a) }?;
        Ok(())
    }

    /// Writable, so it can later be deleted without clearing a read-only flag first.
    pub fn snapshot(src: &Path, dst: &Path) -> io::Result<()> {
        let from = File::open(src)?;
        let (dir, a) = at(dst, i64::from(from.as_raw_fd()))?;
        // SAFETY: as in `create`; `from` stays open until the call returns.
        unsafe { snap_create(dir.as_raw_fd(), &a) }?;
        Ok(())
    }

    /// Swaps two paths in one step; through the raw syscall, as musl has no wrapper.
    pub fn exchange(a: &Path, b: &Path) -> io::Result<()> {
        let a = CString::new(a.as_os_str().as_bytes())?;
        let b = CString::new(b.as_os_str().as_bytes())?;
        // SAFETY: both paths are NUL-terminated and outlive the call.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD,
                a.as_ptr(),
                libc::AT_FDCWD,
                b.as_ptr(),
                libc::RENAME_EXCHANGE,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub fn delete(path: &Path) -> io::Result<()> {
        let (dir, a) = at(path, 0)?;
        // SAFETY: as in `create`.
        unsafe { snap_destroy(dir.as_raw_fd(), &a) }?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn subvolume_names_fit_the_kernel_args() {
        assert!(subvol::args(b"debian", 3).is_ok());
        assert!(subvol::args(b"", 0).is_err());
        assert!(subvol::args(b"a/b", 0).is_err());
        assert!(subvol::args(b"a\0b", 0).is_err());
        assert!(subvol::args(b".", 0).is_err());
        assert!(subvol::args(b"..", 0).is_err());
        assert!(subvol::args(&[b'x'; 4088], 0).is_err());
    }

    #[tokio::test]
    async fn refuses_a_working_directory_that_is_no_subvolume()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let mut ctx = HookCtx {
            mirror_name: "debian".into(),
            working_dir: tmp.path().into(),
            upstream_url: String::new(),
            log_dir: PathBuf::new(),
            log_file: PathBuf::new(),
            attempt: 0,
            env: HashMap::new(),
        };
        let hook = BtrfsSnapshotHook::new(tmp.path().join("snap"));
        let err = hook.pre_job(&mut ctx).await.err().ok_or("must refuse")?;
        assert!(
            err.to_string().contains("is not a Btrfs subvolume"),
            "{err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn pre_exec_refuses_plain_directory_and_missing_path()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let hook = BtrfsSnapshotHook::new(tmp.path().join("snap"));
        let mut plain_ctx = HookCtx {
            mirror_name: "debian".into(),
            working_dir: tmp.path().into(),
            upstream_url: String::new(),
            log_dir: PathBuf::new(),
            log_file: PathBuf::new(),
            attempt: 1,
            env: HashMap::new(),
        };
        let err = hook
            .pre_exec(&mut plain_ctx)
            .await
            .err()
            .ok_or("plain dir must fail")?;
        assert!(
            err.to_string().contains("is not a Btrfs subvolume"),
            "{err}"
        );

        let missing = tmp.path().join("absent");
        let mut missing_ctx = HookCtx {
            working_dir: missing.clone(),
            ..plain_ctx
        };
        let err = hook
            .pre_exec(&mut missing_ctx)
            .await
            .err()
            .ok_or("missing path must fail")?;
        assert!(
            err.to_string()
                .contains("does not exist as a Btrfs subvolume"),
            "{err}"
        );
        assert!(!missing.exists());
        Ok(())
    }

    #[test]
    fn publish_succeeds_when_delete_after_swap_fails() {
        use std::cell::RefCell;

        let calls = RefCell::new(Vec::new());
        let res = publish_with(
            Path::new("/work/debian"),
            Path::new("/publish/debian"),
            |_src, dst| {
                calls.borrow_mut().push(format!("snap:{}", dst.display()));
                Ok(())
            },
            |p| {
                if p == Path::new("/publish/.debian.new") {
                    Err(io::Error::new(io::ErrorKind::NotFound, "absent"))
                } else {
                    Ok(p == Path::new("/publish/debian"))
                }
            },
            |a, b| {
                calls
                    .borrow_mut()
                    .push(format!("exch:{}:{}", a.display(), b.display()));
                Ok(())
            },
            |_src, _dst| Err(io_err(io::Error::other("unexpected rename"))),
            |p| {
                calls.borrow_mut().push(format!("del:{}", p.display()));
                Err(io_err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "user_subvol_rm_allowed missing",
                )))
            },
        );
        assert!(res.is_ok(), "{res:?}");
        assert_eq!(
            *calls.borrow(),
            vec![
                "snap:/publish/.debian.new",
                "exch:/publish/.debian.new:/publish/debian",
                "del:/publish/.debian.new",
            ]
        );
    }

    #[test]
    fn publish_cleans_staging_when_exchange_fails() {
        use std::cell::Cell;

        let deleted = Cell::new(false);
        let res = publish_with(
            Path::new("/work/debian"),
            Path::new("/publish/debian"),
            |_src, _dst| Ok(()),
            |p| {
                if p == Path::new("/publish/.debian.new") {
                    Err(io::Error::new(io::ErrorKind::NotFound, "absent"))
                } else {
                    Ok(p == Path::new("/publish/debian"))
                }
            },
            |_a, _b| Err(io_err(io::Error::other("swap failed"))),
            |_src, _dst| Ok(()),
            |p| {
                assert_eq!(p, Path::new("/publish/.debian.new"));
                deleted.set(true);
                Ok(())
            },
        );
        assert!(res.is_err());
        assert!(deleted.get());
    }

    #[test]
    fn publish_reports_config_error_even_if_staging_cleanup_fails()
    -> Result<(), Box<dyn std::error::Error>> {
        let res = publish_with(
            Path::new("/work/debian"),
            Path::new("/publish/debian"),
            |_src, _dst| Ok(()),
            |p| {
                if p == Path::new("/publish/.debian.new") {
                    Err(io::Error::new(io::ErrorKind::NotFound, "absent"))
                } else {
                    Ok(false)
                }
            },
            |_a, _b| Ok(()),
            |_src, _dst| Ok(()),
            |_p| Err(io_err(io::Error::other("delete failed"))),
        );
        let err = res.err().ok_or("non-subvolume publish target must fail")?;
        assert!(err.to_string().contains("is not a Btrfs snapshot"), "{err}");
        Ok(())
    }

    #[test]
    fn publish_refuses_working_dir_overlapping_staging_or_snapshot_without_deleting()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::cell::Cell;

        for (dir, snap) in [
            ("/srv/publish/.debian.new", "/srv/publish/debian"),
            ("/srv/publish/debian", "/srv/publish/debian"),
            ("/srv/publish", "/srv/publish/debian"),
        ] {
            let deleted = Cell::new(false);
            let snapped = Cell::new(false);
            let res = publish_with(
                Path::new(dir),
                Path::new(snap),
                |_src, _dst| {
                    snapped.set(true);
                    Ok(())
                },
                |_p| Ok(true),
                |_a, _b| Ok(()),
                |_src, _dst| Ok(()),
                |_p| {
                    deleted.set(true);
                    Ok(())
                },
            );
            let err = res.err().ok_or("overlapping working dir must fail")?;
            assert!(err.to_string().contains("overlaps"), "{err}");
            assert!(!deleted.get(), "must not delete working subvolume");
            assert!(!snapped.get(), "must not snapshot overlapping path");
        }
        Ok(())
    }
}
