//! The ZFS and Btrfs hooks on real filesystems. Needs a Btrfs mount and a ZFS dataset's mount point:
//! `sudo env HUSTSYNC_BTRFS=<dir> HUSTSYNC_ZFS=<dir> <test binary> --ignored --test-threads=1`.

#![cfg(target_os = "linux")]

use std::{
    collections::HashMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use hustsync_worker::hooks::{BtrfsSnapshotHook, HookCtx, JobHook, ZfsHook, btrfs::subvol};

use nix::sys::stat::{Mode, umask};

type Res<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct UmaskGuard(Mode);

impl Drop for UmaskGuard {
    fn drop(&mut self) {
        let _ = umask(self.0);
    }
}

fn ctx(name: &str, dir: &Path) -> HookCtx {
    HookCtx {
        mirror_name: name.into(),
        working_dir: dir.into(),
        upstream_url: String::new(),
        log_dir: PathBuf::new(),
        log_file: PathBuf::new(),
        attempt: 0,
        env: HashMap::new(),
    }
}

fn scratch(var: &str) -> Res<Option<PathBuf>> {
    if let Some(dir) = std::env::var_os(var).filter(|v| !v.is_empty()) {
        return Ok(Some(PathBuf::from(dir)));
    }
    if std::env::var_os("HUSTSYNC_REQUIRE_MOUNTS").is_some() || std::env::var_os("CI").is_some() {
        return Err(format!("{var} is required when HUSTSYNC_REQUIRE_MOUNTS or CI is set").into());
    }
    eprintln!("skipped: {var} is not set");
    Ok(None)
}

#[tokio::test]
#[ignore = "needs a Btrfs mount in HUSTSYNC_BTRFS"]
async fn btrfs_creates_the_subvolume_and_swaps_in_each_snapshot() -> Res {
    let Some(base) = scratch("HUSTSYNC_BTRFS")? else {
        return Ok(());
    };
    let work = base.join("debian");
    let publish = base.join("publish");
    let snap = publish.join("debian");
    fs::create_dir_all(&publish)?;
    let hook = BtrfsSnapshotHook::new(&snap);
    let mut c = ctx("debian", &work);

    {
        let _mask = UmaskGuard(umask(Mode::from_bits_truncate(0o077)));
        hook.pre_job(&mut c).await?;
    }
    assert_eq!(
        fs::metadata(&work)?.ino(),
        256,
        "working dir must be a subvolume"
    );
    assert_eq!(
        fs::metadata(&work)?.mode() & 0o777,
        0o755,
        "created subvolume must be readable despite restrictive umask"
    );
    hook.pre_job(&mut c).await?;

    fs::write(work.join("Release"), "1")?;
    hook.post_success(&mut c).await?;
    assert_eq!(fs::read_to_string(snap.join("Release"))?, "1");
    assert_eq!(fs::metadata(&snap)?.mode() & 0o777, 0o755);

    fs::write(work.join("Release"), "2")?;
    fs::write(work.join("InRelease"), "2")?;
    hook.post_success(&mut c).await?;
    assert_eq!(fs::read_to_string(snap.join("Release"))?, "2");
    assert!(snap.join("InRelease").exists());
    assert!(
        !publish.join(".debian.new").exists(),
        "the old snapshot must be gone"
    );
    assert!(subvol::is_subvolume(&snap)?);

    hook.post_fail(&mut c).await?;
    assert_eq!(fs::read_to_string(snap.join("Release"))?, "2");

    subvol::delete(&snap)?;
    subvol::delete(&work)?;
    fs::remove_dir(&publish)?;
    Ok(())
}

#[tokio::test]
#[ignore = "needs a Btrfs mount in HUSTSYNC_BTRFS"]
async fn btrfs_succeeds_when_old_snapshot_delete_fails() -> Res {
    let Some(base) = scratch("HUSTSYNC_BTRFS")? else {
        return Ok(());
    };
    let work = base.join("pin-work");
    let publish = base.join("pin-publish");
    let snap = publish.join("debian");
    let staged = publish.join(".debian.new");
    fs::create_dir_all(&publish)?;
    let hook = BtrfsSnapshotHook::new(&snap);
    let mut c = ctx("debian", &work);

    hook.pre_job(&mut c).await?;
    fs::write(work.join("Release"), "1")?;
    hook.post_success(&mut c).await?;

    // A nested child subvolume prevents BTRFS_IOC_SNAP_DESTROY on `snap` once swapped.
    subvol::create(&snap.join("pin"))?;
    fs::write(work.join("Release"), "2")?;
    hook.post_success(&mut c).await?;
    assert_eq!(fs::read_to_string(snap.join("Release"))?, "2");
    assert!(staged.join("pin").exists());

    subvol::delete(&staged.join("pin"))?;
    fs::write(work.join("Release"), "3")?;
    hook.post_success(&mut c).await?;
    assert_eq!(fs::read_to_string(snap.join("Release"))?, "3");
    assert!(!staged.exists());

    subvol::delete(&snap)?;
    subvol::delete(&work)?;
    fs::remove_dir(&publish)?;
    Ok(())
}

#[tokio::test]
#[ignore = "needs a Btrfs mount in HUSTSYNC_BTRFS"]
async fn btrfs_refuses_plain_directories() -> Res {
    let Some(base) = scratch("HUSTSYNC_BTRFS")? else {
        return Ok(());
    };
    let plain = base.join("plain");
    fs::create_dir_all(&plain)?;
    let err = BtrfsSnapshotHook::new(base.join("snap"))
        .pre_job(&mut ctx("plain", &plain))
        .await
        .err()
        .ok_or("a plain directory is no subvolume")?;
    assert!(
        err.to_string().contains("is not a Btrfs subvolume"),
        "{err}"
    );

    let work = base.join("arch");
    let mut c = ctx("arch", &work);
    let hook = BtrfsSnapshotHook::new(&plain);
    hook.pre_job(&mut c).await?;
    let err = hook
        .post_success(&mut c)
        .await
        .err()
        .ok_or("a plain directory must not be replaced")?;
    assert!(err.to_string().contains("is not a Btrfs snapshot"), "{err}");
    assert!(!base.join(".plain.new").exists());

    subvol::delete(&work)?;
    fs::remove_dir(&plain)?;
    Ok(())
}

#[tokio::test]
#[ignore = "needs a ZFS dataset mounted at HUSTSYNC_ZFS"]
async fn zfs_accepts_a_dataset_and_refuses_a_directory_inside_it() -> Res {
    let Some(dataset) = scratch("HUSTSYNC_ZFS")? else {
        return Ok(());
    };
    let hook = ZfsHook::new("hstest");
    hook.pre_job(&mut ctx("debian", &dataset)).await?;

    let inner = dataset.join("inner");
    fs::create_dir_all(&inner)?;
    let err = hook
        .pre_job(&mut ctx("inner", &inner))
        .await
        .err()
        .ok_or("a directory inside a dataset is not a dataset")?;
    assert!(err.to_string().contains("is not a mount point"), "{err}");
    fs::remove_dir(&inner)?;
    Ok(())
}
