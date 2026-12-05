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
        let found = tokio::task::spawn_blocking(move || refusal(&dir))
            .await
            .map_err(|e| HookError::io(HOOK_NAME, io::Error::other(e)))?;
        let why = match found {
            Ok(None) => return Ok(()),
            Ok(Some(why)) => why,
            Err(e) if e.kind() == io::ErrorKind::NotFound => "does not exist",
            Err(e) => return Err(HookError::io(HOOK_NAME, e)),
        };
        Err(HookError::config(
            HOOK_NAME,
            format!("{} {why}; {}", ctx.working_dir.display(), self.help(ctx)),
        ))
    }

    fn help(&self, ctx: &HookCtx) -> String {
        let dataset = format!("{}/{}", self.pool, ctx.mirror_name).to_lowercase();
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

/// Why `dir` is no dataset of its own, or `None` when it is one.
fn refusal(dir: &Path) -> io::Result<Option<&'static str>> {
    if statfs(dir)?.filesystem_type() != ZFS {
        return Ok(Some("is not on ZFS"));
    }
    let own = std::fs::metadata(dir)?.dev() != std::fs::metadata(dir.join(".."))?.dev();
    if !own {
        return Ok(Some("is not a mount point"));
    }
    if let Ok(mountinfo) = std::fs::read_to_string("/proc/self/mountinfo")
        && let Ok(canon) = std::fs::canonicalize(dir)
        && !mountinfo_allows_dataset(&mountinfo, &canon)
    {
        return Ok(Some("is a bind mount, not a ZFS dataset root"));
    }
    Ok(None)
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

/// Returns true when the deepest mount covering `dir` is `dir` itself on `zfs` with root `/`.
fn mountinfo_allows_dataset(mountinfo: &str, dir: &Path) -> bool {
    let mut best: Option<(usize, String, &str)> = None;
    for line in mountinfo.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let mut pre_fields = pre.split_whitespace();
        let (_id, _parent, _dev) = (pre_fields.next(), pre_fields.next(), pre_fields.next());
        let (Some(root), Some(mp)) = (pre_fields.next(), pre_fields.next()) else {
            continue;
        };
        let Some(fs_type) = post.split_whitespace().next() else {
            continue;
        };
        let mp = unescape_mountinfo(mp);
        let mp_path = Path::new(&mp);
        if dir.starts_with(mp_path) {
            let depth = mp_path.as_os_str().len();
            if best
                .as_ref()
                .is_none_or(|(best_len, _, _)| depth >= *best_len)
            {
                best = Some((depth, unescape_mountinfo(root), fs_type));
            }
        }
    }
    matches!(best, Some((len, ref root, "zfs")) if root == "/" && len == dir.as_os_str().len())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, path::PathBuf};

    use super::*;

    type Res = Result<(), Box<dyn std::error::Error>>;

    async fn refusal(dir: impl Into<PathBuf>) -> Result<String, &'static str> {
        let mut ctx = HookCtx {
            mirror_name: "Debian".into(),
            working_dir: dir.into(),
            upstream_url: String::new(),
            log_dir: PathBuf::new(),
            log_file: PathBuf::new(),
            attempt: 0,
            env: HashMap::new(),
        };
        let hook = ZfsHook::new("tank/mirrors");
        let err = hook.pre_job(&mut ctx).await.err().ok_or("must refuse")?;
        Ok(err.to_string())
    }

    #[tokio::test]
    async fn refuses_other_filesystems_and_says_how_to_fix_it() -> Res {
        let tmp = tempfile::tempdir()?;
        let msg = refusal(tmp.path()).await?;
        assert!(msg.contains("is not on ZFS"), "{msg}");
        assert!(msg.contains("zfs create 'tank/mirrors/debian'"), "{msg}");
        assert!(msg.contains("zfs set mountpoint="), "{msg}");
        Ok(())
    }

    #[tokio::test]
    async fn refuses_a_missing_directory() -> Res {
        let tmp = tempfile::tempdir()?;
        let msg = refusal(tmp.path().join("gone")).await?;
        assert!(msg.contains("does not exist"), "{msg}");
        Ok(())
    }

    #[test]
    fn mountinfo_rejects_bind_mounts_and_accepts_dataset_roots() {
        let sample = "\
36 25 0:30 / /srv/mirror/debian rw,relatime - zfs tank/mirrors/debian rw,xattr\n\
37 25 0:30 /subdir /srv/mirror/bind rw,relatime - zfs tank/shared rw,xattr\n\
38 25 0:30 / /srv/my\\040mirrors/debian rw,relatime - zfs tank/space rw,xattr\n";
        assert!(mountinfo_allows_dataset(
            sample,
            Path::new("/srv/mirror/debian")
        ));
        assert!(mountinfo_allows_dataset(
            sample,
            Path::new("/srv/my mirrors/debian")
        ));
        assert!(!mountinfo_allows_dataset(
            sample,
            Path::new("/srv/mirror/bind")
        ));
    }
}
