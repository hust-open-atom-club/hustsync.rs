//! Log-file layout matching Go `worker/loglimit_hook.go`.
//!
//! On `pre_exec`:
//!   - Rotate out oldest `<mirror>_*.log*` files beyond the retention budget.
//!   - Create a fresh timestamped log file
//!     `<log_dir>/<mirror>_<YYYY-MM-DD_HH_MM>.log` and update the
//!     `HookCtx.log_file` so downstream hooks + the provider write to it.
//!   - (Re)point `<log_dir>/latest` at the new file.
//!
//! On `post_fail`: rename the current file to `<...>.log.fail` and
//! re-point the `latest` symlink.
//!
//! `log_retention` files stay on disk after each rotation: the fresh one
//! plus `log_retention - 1` older ones. The default of 10 matches Go.
//! With `log_gzip`, the older ones are kept as `.gz`.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use async_trait::async_trait;
use chrono::{DateTime, Local};
use flate2::{Compression, write::GzEncoder};
use tokio::fs;

use super::{HookCtx, HookError, JobHook};

/// Matches Go's `LogDirTimeFormat = "2006-01-02_15_04"` — minute
/// precision, no seconds; hour and minute joined by `_`, not `-`.
const TIMESTAMP_FMT: &str = "%Y-%m-%d_%H_%M";

/// Files per mirror after rotation, as Go keeps 9 old ones plus the new one.
pub const RETENTION: usize = 10;

const HOOK_NAME: &str = "loglimit";
const LATEST_LINK: &str = "latest";

pub struct LogLimitHook {
    keep: usize,
    gzip: bool,
}

impl LogLimitHook {
    pub fn new() -> Self {
        Self::retaining(RETENTION)
    }

    /// Keeps `keep` log files per mirror, at least one.
    pub fn retaining(keep: usize) -> Self {
        Self {
            keep: keep.max(1),
            gzip: false,
        }
    }

    /// Compresses the older logs kept by rotation.
    pub const fn gzip(self, on: bool) -> Self {
        Self { gzip: on, ..self }
    }

    fn latest_symlink(&self, ctx: &HookCtx) -> PathBuf {
        // Go writes a bare `latest` sibling in the per-mirror log dir;
        // dashboards and operator `tail -f` commands key off this
        // exact filename.
        ctx.log_dir.join(LATEST_LINK)
    }

    fn prefix(&self, ctx: &HookCtx) -> String {
        format!("{}_", ctx.mirror_name)
    }

    /// Return all files in `log_dir` whose name starts with
    /// `<mirror>_` and contains `.log` (including `.log.fail` and
    /// `.log.gz`). Excludes the `latest` symlink itself.
    async fn mirror_logs(&self, ctx: &HookCtx) -> Result<Vec<(PathBuf, SystemTime)>, HookError> {
        let mut out = Vec::new();
        let prefix = self.prefix(ctx);
        let mut iter = match fs::read_dir(&ctx.log_dir).await {
            Ok(i) => i,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
            Err(e) => return Err(HookError::io(HOOK_NAME, e)),
        };
        while let Some(entry) = iter
            .next_entry()
            .await
            .map_err(|e| HookError::io(HOOK_NAME, e))?
        {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if !is_mirror_log(&prefix, &name) {
                continue;
            }
            if name == LATEST_LINK {
                continue;
            }
            let Ok(meta) = entry.metadata().await else {
                continue;
            };
            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            out.push((entry.path(), mtime));
        }
        // Newest first.
        out.sort_by_key(|(_, t)| std::cmp::Reverse(*t));
        Ok(out)
    }

    async fn rotate(&self, ctx: &HookCtx) -> Result<(), HookError> {
        let mut files = self.mirror_logs(ctx).await?;
        let stale = files.split_off((self.keep - 1).min(files.len()));
        if self.gzip {
            for (path, _) in files {
                if path.extension().is_some_and(|e| e == "gz") {
                    continue;
                }
                let p = path.clone();
                if let Err(e) = tokio::task::spawn_blocking(move || compress(&p))
                    .await
                    .map_err(io::Error::other)
                    .flatten()
                {
                    tracing::warn!("{HOOK_NAME}: gzip {}: {e}", path.display());
                }
            }
        }
        for (path, _) in stale {
            if let Err(e) = fs::remove_file(&path).await {
                // Don't fail the sync on a rotation glitch; logged and
                // continue so the fresh log file still gets created.
                tracing::warn!(
                    "{HOOK_NAME}: failed to remove {}: {} — continuing",
                    path.display(),
                    e
                );
            }
        }
        Ok(())
    }

    async fn point_symlink(&self, target: &Path, link: &Path) -> Result<(), HookError> {
        let _ = fs::remove_file(link).await;
        #[cfg(unix)]
        {
            fs::symlink(target, link)
                .await
                .map_err(|e| HookError::io(HOOK_NAME, e))?;
        }
        #[cfg(not(unix))]
        {
            // No symlink support — write a plain file containing the
            // target path so dashboards at least find it.
            fs::write(link, target.to_string_lossy().as_bytes())
                .await
                .map_err(|e| HookError::io(HOOK_NAME, e))?;
        }
        Ok(())
    }

    /// Format a log-file name from a given instant. Test helper that
    /// keeps the timestamp pattern in one place.
    pub fn format_name(mirror: &str, when: DateTime<Local>) -> String {
        format!("{}_{}.log", mirror, when.format(TIMESTAMP_FMT))
    }
}

fn is_timestamp_prefix(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() > 16
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
        && b[10] == b'_'
        && b[11..13].iter().all(u8::is_ascii_digit)
        && b[13] == b'_'
        && b[14..16].iter().all(u8::is_ascii_digit)
        && b[16] == b'.'
}

fn is_mirror_log(prefix: &str, name: &str) -> bool {
    let Some(rest) = name.strip_prefix(prefix) else {
        return false;
    };
    if !name.contains(".log") {
        return false;
    }
    if is_timestamp_prefix(rest) {
        return true;
    }
    // Reject `<other>_YYYY-MM-DD_HH_MM.log*` belonging to another mirror sharing a prefix.
    !rest
        .match_indices('_')
        .any(|(idx, _)| is_timestamp_prefix(&rest[idx + 1..]))
}

/// Replaces `path` with a collision-free `<path>.gz`, keeping its mtime so rotation order holds.
fn compress(path: &Path) -> io::Result<()> {
    let src = File::open(path)?;
    let mtime = src.metadata()?.modified()?;
    let (dest, file) = open_unique_gz(path)?;
    let tmp = temp_gz_path(&dest);
    let write_res = (|| -> io::Result<()> {
        let tmp_file = File::options().write(true).create_new(true).open(&tmp)?;
        let mut enc = GzEncoder::new(tmp_file, Compression::default());
        io::copy(&mut io::BufReader::new(src), &mut enc)?;
        enc.finish()?.set_modified(mtime)?;
        std::fs::rename(&tmp, &dest)?;
        Ok(())
    })();
    drop(file);
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        let _ = std::fs::remove_file(&dest);
        return Err(e);
    }
    std::fs::remove_file(path)
}

fn open_unique_gz(path: &Path) -> io::Result<(PathBuf, File)> {
    let base = path.as_os_str().to_string_lossy();
    let first = PathBuf::from(format!("{base}.gz"));
    match File::options().write(true).create_new(true).open(&first) {
        Ok(f) => return Ok((first, f)),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    for n in 1u32..1000 {
        let cand = PathBuf::from(format!("{base}.{n}.gz"));
        match File::options().write(true).create_new(true).open(&cand) {
            Ok(f) => return Ok((cand, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "too many colliding log archives",
    ))
}

fn temp_gz_path(dest: &Path) -> PathBuf {
    let mut os = dest.as_os_str().to_owned();
    os.push(format!(".tmp.{}", std::process::id()));
    PathBuf::from(os)
}

impl Default for LogLimitHook {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl JobHook for LogLimitHook {
    fn name(&self) -> &str {
        HOOK_NAME
    }

    async fn pre_exec(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        fs::create_dir_all(&ctx.log_dir)
            .await
            .map_err(|e| HookError::io(HOOK_NAME, e))?;

        self.rotate(ctx).await?;

        let name = Self::format_name(&ctx.mirror_name, Local::now());
        let new_file = ctx.log_dir.join(&name);
        // `touch` the new file so it exists and mtime is fresh.
        fs::File::create(&new_file)
            .await
            .map_err(|e| HookError::io(HOOK_NAME, e))?;

        ctx.log_file = new_file.clone();
        self.point_symlink(&new_file, &self.latest_symlink(ctx))
            .await?;
        // Surface the log_file to subsequent hooks / provider env.
        // HUSTSYNC_LOG_FILE is canonical; TUNASYNC_LOG_FILE is a legacy alias.
        let as_str = new_file.to_string_lossy().into_owned();
        ctx.env.insert("HUSTSYNC_LOG_FILE".into(), as_str.clone());
        ctx.env.insert("TUNASYNC_LOG_FILE".into(), as_str);

        Ok(())
    }

    async fn post_fail(&self, ctx: &mut HookCtx) -> Result<(), HookError> {
        if fs::metadata(&ctx.log_file).await.is_err() {
            return Ok(());
        }
        let failed = ctx.log_file.with_extension("log.fail");
        if let Err(e) = fs::rename(&ctx.log_file, &failed).await {
            tracing::warn!(
                "{HOOK_NAME}: failed to rename {} → {}: {} — leaving original in place",
                ctx.log_file.display(),
                failed.display(),
                e
            );
            return Ok(());
        }
        ctx.log_file = failed.clone();
        self.point_symlink(&failed, &self.latest_symlink(ctx))
            .await?;
        Ok(())
    }
}
