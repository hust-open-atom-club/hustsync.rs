use std::{fs, io::ErrorKind, path::PathBuf};

use anyhow::{Context, Result, bail};
use tracing::warn;

/// RAII guard that writes the current process ID to a pidfile and removes it
/// on drop if the file still records the same PID.
#[derive(Debug)]
pub struct PidFileGuard {
    path: PathBuf,
    pid: u32,
}

impl PidFileGuard {
    /// Create or atomically replace the pidfile at `path` with the current PID.
    pub fn create(path: impl Into<PathBuf>) -> Result<Self> {
        Self::create_with_pid(path.into(), std::process::id())
    }

    fn create_with_pid(path: PathBuf, pid: u32) -> Result<Self> {
        if path.as_os_str().is_empty() {
            bail!("pidfile path must not be empty");
        }

        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                anyhow::anyhow!("pidfile path must end in a file name: {}", path.display())
            })?;

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .with_context(|| format!("create pidfile parent directory {}", parent.display()))?;
        }

        let tmp_name = format!(".{file_name}.{pid}.tmp");
        let tmp_path = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
            _ => PathBuf::from(tmp_name),
        };

        let content = format!("{pid}\n");
        if let Err(err) = fs::write(&tmp_path, content) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err)
                .with_context(|| format!("write temporary pidfile {}", tmp_path.display()));
        }

        if let Err(err) = fs::rename(&tmp_path, &path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err).with_context(|| {
                format!(
                    "install pidfile {} from {}",
                    path.display(),
                    tmp_path.display()
                )
            });
        }

        Ok(Self { path, pid })
    }

    #[cfg(test)]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        let Ok(contents) = fs::read_to_string(&self.path) else {
            return;
        };
        if contents.trim().parse::<u32>().ok() != Some(self.pid) {
            return;
        }
        if let Err(err) = fs::remove_file(&self.path)
            && err.kind() != ErrorKind::NotFound
        {
            warn!("Failed to remove pidfile {}: {err}", self.path.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_temp_dir(label: &str) -> Result<PathBuf> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system time before unix epoch")?
            .as_nanos();
        Ok(std::env::temp_dir().join(format!(
            "hustsync-pidfile-{label}-{}-{nanos}",
            std::process::id()
        )))
    }

    #[test]
    fn create_writes_pid_creates_parents_and_cleans_up_on_drop() -> Result<()> {
        let dir = unique_temp_dir("basic")?;
        let pid_path = dir.join("nested").join("hustsync.manager.pid");

        {
            let guard = PidFileGuard::create(&pid_path)?;
            assert_eq!(guard.path(), pid_path.as_path());
            let written = fs::read_to_string(&pid_path)?;
            assert_eq!(written, format!("{}\n", std::process::id()));
        }

        assert!(
            !pid_path.exists(),
            "pidfile should be removed when guard is dropped"
        );
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn create_overwrites_stale_pidfile() -> Result<()> {
        let dir = unique_temp_dir("overwrite")?;
        let pid_path = dir.join("hustsync.worker.pid");
        fs::create_dir_all(&dir)?;
        fs::write(&pid_path, "999999\n")?;

        {
            let _guard = PidFileGuard::create_with_pid(pid_path.clone(), 4242)?;
            let written = fs::read_to_string(&pid_path)?;
            assert_eq!(written, "4242\n");
        }

        assert!(!pid_path.exists());
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn drop_preserves_pidfile_if_overwritten_by_another_process() -> Result<()> {
        let dir = unique_temp_dir("replaced")?;
        let pid_path = dir.join("hustsync.manager.pid");

        {
            let _guard = PidFileGuard::create_with_pid(pid_path.clone(), 1111)?;
            fs::write(&pid_path, "2222\n")?;
        }

        let remaining = fs::read_to_string(&pid_path)?;
        assert_eq!(remaining, "2222\n");
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn create_rejects_empty_path() -> Result<()> {
        match PidFileGuard::create(PathBuf::new()) {
            Ok(_) => bail!("empty path must fail"),
            Err(err) => assert!(err.to_string().contains("must not be empty")),
        }
        Ok(())
    }
}
