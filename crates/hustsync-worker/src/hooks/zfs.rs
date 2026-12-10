//! `[zfs]`: refuses to sync into a directory that is not a ZFS dataset of its own,
//! so a missing dataset cannot fill the parent with one mirror's data.

use std::{io, os::unix::fs::MetadataExt, path::Path};

use async_trait::async_trait;
use nix::sys::statfs::{FsType, statfs};

use super::{HookCtx, HookError, JobHook};

const HOOK_NAME: &str = "zfs";

/// `ZFS_SUPER_MAGIC`; nix names only the filesystems in the kernel tree.
const ZFS: FsType = FsType(0x2fc1_2fc1);

pub struct ZfsHook {
    pool: String,
}

impl ZfsHook {
    pub fn new(pool: impl Into<String>) -> Self {
        Self { pool: pool.into() }
    }

    async fn check(&self, ctx: &HookCtx) -> Result<(), HookError> {
        let dir = ctx.working_dir.clone();
        let expected = expected_dataset(&self.pool, &ctx.mirror_name);
        let expected_for_help = expected.clone();
        let found = tokio::task::spawn_blocking(move || refusal(&dir, &expected))
            .await
            .map_err(|e| HookError::io(HOOK_NAME, io::Error::other(e)))?;
        let why = match found {
            Ok(None) => return Ok(()),
            Ok(Some(why)) => why,
            Err(e) => return Err(HookError::io(HOOK_NAME, e)),
        };
        Err(HookError::config(
            HOOK_NAME,
            format!(
                "{} {why}; {}",
                ctx.working_dir.display(),
                Self::help(ctx, &expected_for_help)
            ),
        ))
    }

    fn help(ctx: &HookCtx, dataset: &str) -> String {
        let dir = ctx.working_dir.display();
        let uid = nix::unistd::geteuid();
        let own = if uid.is_root() {
            String::new()
        } else {
            format!(" && chown {uid} '{dir}'")
        };
        format!(
            "create it with: zfs create '{dataset}' && zfs set mountpoint='{dir}' '{dataset}'{own}"
        )
    }
}

#[async_trait]
impl JobHook for ZfsHook {
    fn name(&self) -> &str {
        HOOK_NAME
    }

    async fn pre_job(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        self.check(ctx).await
    }

    async fn pre_exec(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        self.check(ctx).await
    }
}

fn expected_dataset(pool: &str, mirror: &str) -> String {
    format!("{}/{}", pool.trim().trim_end_matches('/'), mirror)
}

/// Why `dir` is no dataset of its own, or `None` when it is the expected dataset.
fn refusal(dir: &Path, expected_dataset: &str) -> io::Result<Option<&'static str>> {
    let fs = match statfs(dir) {
        Ok(fs) => fs,
        Err(nix::errno::Errno::ENOENT) => return Ok(Some("does not exist")),
        Err(e) => return Err(io::Error::from(e)),
    };
    if fs.filesystem_type() != ZFS {
        return Ok(Some("is not on ZFS"));
    }
    let dir_meta = match std::fs::metadata(dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Some("does not exist")),
        Err(e) => return Err(e),
    };
    let parent_meta = std::fs::metadata(dir.join(".."))?;
    if dir_meta.dev() == parent_meta.dev() {
        return Ok(Some("is not a mount point"));
    }
    verify_mountinfo(dir, Path::new("/proc/self/mountinfo"), expected_dataset)
}

fn verify_mountinfo(
    dir: &Path,
    mountinfo_path: &Path,
    expected_dataset: &str,
) -> io::Result<Option<&'static str>> {
    let mountinfo = std::fs::read_to_string(mountinfo_path)
        .map_err(|e| io::Error::new(e.kind(), format!("read {}: {e}", mountinfo_path.display())))?;
    let canon = std::fs::canonicalize(dir)
        .map_err(|e| io::Error::new(e.kind(), format!("canonicalize {}: {e}", dir.display())))?;
    Ok(mountinfo_refusal(&mountinfo, &canon, expected_dataset))
}

/// Decodes octal escapes (`\040`, `\011`, `\012`, `\134`) in `/proc/self/mountinfo` paths.
fn unescape_mountinfo(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4]
                .iter()
                .all(|b| (b'0'..=b'7').contains(b))
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

fn parse_mountinfo_line(line: &str) -> Option<(String, String, &str, String)> {
    let (pre, post) = line.split_once(" - ")?;
    let mut pre_fields = pre.split_whitespace();
    let (_id, _parent, _dev) = (pre_fields.next(), pre_fields.next(), pre_fields.next());
    let (root, mp) = (pre_fields.next()?, pre_fields.next()?);
    let mut post_fields = post.split_whitespace();
    let fs_type = post_fields.next()?;
    let source = post_fields.next()?;
    Some((
        unescape_mountinfo(root),
        unescape_mountinfo(mp),
        fs_type,
        unescape_mountinfo(source),
    ))
}

/// Returns a refusal reason unless the deepest mount covering `dir` is its own expected ZFS dataset root.
fn mountinfo_refusal(mountinfo: &str, dir: &Path, expected: &str) -> Option<&'static str> {
    let mut best: Option<(usize, String, String, &str)> = None;
    for line in mountinfo.lines() {
        let Some((root, mp, fs_type, source)) = parse_mountinfo_line(line) else {
            continue;
        };
        let mp_path = Path::new(&mp);
        if dir.starts_with(mp_path) {
            let depth = mp_path.as_os_str().len();
            if best
                .as_ref()
                .is_none_or(|(best_len, _, _, _)| depth >= *best_len)
            {
                best = Some((depth, root, source, fs_type));
            }
        }
    }
    let Some((len, root, source, fs_type)) = best else {
        return Some("is a bind mount, not a ZFS dataset root");
    };
    if fs_type != "zfs" || root != "/" || len != dir.as_os_str().len() {
        return Some("is a bind mount, not a ZFS dataset root");
    }
    if source == expected {
        None
    } else {
        Some("is not the configured ZFS dataset")
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, path::PathBuf};

    use super::*;

    type Res = Result<(), Box<dyn std::error::Error>>;

    async fn check_refusal_for(
        pool: &str,
        mirror: &str,
        dir: impl Into<PathBuf>,
    ) -> Result<String, &'static str> {
        let mut ctx = HookCtx {
            mirror_name: mirror.into(),
            working_dir: dir.into(),
            upstream_url: String::new(),
            log_dir: PathBuf::new(),
            log_file: PathBuf::new(),
            attempt: 0,
            env: HashMap::new(),
        };
        let hook = ZfsHook::new(pool);
        let err = hook.pre_job(&mut ctx).await.err().ok_or("must refuse")?;
        Ok(err.to_string())
    }

    async fn check_refusal(dir: impl Into<PathBuf>) -> Result<String, &'static str> {
        check_refusal_for("Tank/Mirrors/", "Debian", dir).await
    }

    #[tokio::test]
    async fn refuses_other_filesystems_and_says_how_to_fix_it() -> Res {
        let tmp = tempfile::tempdir()?;
        let msg = check_refusal(tmp.path()).await?;
        assert!(msg.contains("is not on ZFS"), "{msg}");
        assert!(msg.contains("zfs create 'Tank/Mirrors/Debian'"), "{msg}");
        assert!(msg.contains("zfs set mountpoint="), "{msg}");
        assert!(msg.contains("'Tank/Mirrors/Debian'"), "{msg}");
        assert!(!msg.contains("//"), "{msg}");
        Ok(())
    }

    #[tokio::test]
    async fn refuses_a_missing_directory() -> Res {
        let tmp = tempfile::tempdir()?;
        let msg = check_refusal(tmp.path().join("gone")).await?;
        assert!(msg.contains("does not exist"), "{msg}");
        Ok(())
    }

    #[test]
    fn mountinfo_rejects_bind_mounts_mismatched_datasets_and_accepts_expected_roots() {
        let sample = "\
36 25 0:30 / /srv/mirror/debian rw,relatime - zfs tank/mirrors/debian rw,xattr\n\
37 25 0:30 /subdir /srv/mirror/bind rw,relatime - zfs tank/shared rw,xattr\n\
38 25 0:30 / /srv/my\\040mirrors/debian rw,relatime - zfs tank/space/debian rw,xattr\n\
39 36 0:31 / /srv/mirror/debian/nested rw,relatime - zfs tank/mirrors/nested rw,xattr\n\
40 25 0:32 / /srv/mirror/other rw,relatime - zfs backup/debian rw,xattr\n\
41 25 0:33 / /srv/mirror/Ubuntu rw,relatime - zfs Tank/Mirrors/Ubuntu rw,xattr\n";
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/mirror/debian"),
                "tank/mirrors/debian"
            ),
            None
        );
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/mirror/debian"),
                "Tank/Mirrors/Debian"
            ),
            Some("is not the configured ZFS dataset")
        );
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/mirror/Ubuntu"),
                "Tank/Mirrors/Ubuntu"
            ),
            None
        );
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/my mirrors/debian"),
                "tank/space/debian"
            ),
            None
        );
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/mirror/debian/nested"),
                "tank/mirrors/nested"
            ),
            None
        );
        assert_eq!(
            mountinfo_refusal(sample, Path::new("/srv/mirror/bind"), "tank/shared/bind"),
            Some("is a bind mount, not a ZFS dataset root")
        );
        assert_eq!(
            mountinfo_refusal(
                sample,
                Path::new("/srv/mirror/other"),
                "tank/mirrors/debian"
            ),
            Some("is not the configured ZFS dataset")
        );
    }

    #[test]
    fn verify_mountinfo_fails_closed_when_mountinfo_unreadable() -> Res {
        let tmp = tempfile::tempdir()?;
        let err = verify_mountinfo(
            tmp.path(),
            &tmp.path().join("missing-mountinfo"),
            "tank/mirrors/debian",
        )
        .err()
        .ok_or("missing mountinfo must return error")?;
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(err.to_string().contains("read "), "{err}");
        Ok(())
    }

    #[test]
    fn verify_mountinfo_fails_closed_when_dir_cannot_be_canonicalized() -> Res {
        let tmp = tempfile::tempdir()?;
        let mountinfo = tmp.path().join("mountinfo");
        std::fs::write(
            &mountinfo,
            "36 25 0:30 / /srv/mirror/debian rw - zfs tank/mirrors/debian rw\n",
        )?;
        let err = verify_mountinfo(
            &tmp.path().join("missing-dir"),
            &mountinfo,
            "tank/mirrors/debian",
        )
        .err()
        .ok_or("uncanonicalizable dir must return error")?;
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(err.to_string().contains("canonicalize "), "{err}");
        Ok(())
    }
}
