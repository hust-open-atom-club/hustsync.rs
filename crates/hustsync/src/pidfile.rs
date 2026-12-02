use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use tracing::warn;

const MAX_TEMP_ATTEMPTS: usize = 64;
const LOCK_TIMEOUT: Duration = Duration::from_millis(500);
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(10);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
static PIDFILE_OP_LOCK: Mutex<()> = Mutex::new(());

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
fn file_identity(meta: &fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;
    FileIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
    }
}

/// RAII guard that writes the current process ID to a pidfile and removes it
/// on drop only if the file still belongs to this guard.
#[derive(Debug)]
pub struct PidFileGuard {
    path: PathBuf,
    pid: u32,
    #[cfg(unix)]
    identity: FileIdentity,
}

impl PidFileGuard {
    /// Create or atomically replace the pidfile at `path` with the current PID.
    pub fn create(path: impl Into<PathBuf>) -> Result<Self> {
        Self::create_with_pid(path.into(), std::process::id())
    }

    fn create_with_pid(path: PathBuf, pid: u32) -> Result<Self> {
        Self::create_with_pid_and_timeout(path, pid, LOCK_TIMEOUT)
    }

    fn create_with_pid_and_timeout(
        path: PathBuf,
        pid: u32,
        lock_timeout: Duration,
    ) -> Result<Self> {
        if path.as_os_str().is_empty() {
            bail!("pidfile path must not be empty");
        }

        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                anyhow::anyhow!("pidfile path must end in a file name: {}", path.display())
            })?
            .to_owned();

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .with_context(|| format!("create pidfile parent directory {}", parent.display()))?;
        }

        let _proc_lock = PIDFILE_OP_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let nonce = next_nonce();
        let (tmp_path, tmp_file) = create_temp_pidfile(&path, &file_name, pid, nonce)?;

        #[cfg(unix)]
        let identity = {
            let meta = tmp_file.metadata().with_context(|| {
                format!("read metadata for temporary pidfile {}", tmp_path.display())
            })?;
            file_identity(&meta)
        };
        drop(tmp_file);

        // On Unix, serialize replacement against an overlapping guard's Drop by
        // taking a bounded nonblocking lock on the currently linked regular file.
        #[cfg(unix)]
        let _existing_lock = match lock_existing_regular_file(&path, lock_timeout) {
            Ok(lock) => lock,
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
        };
        #[cfg(not(unix))]
        let _ = lock_timeout;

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

        Ok(Self {
            path,
            pid,
            #[cfg(unix)]
            identity,
        })
    }

    #[cfg(test)]
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn cleanup_with_timeout(&self, lock_timeout: Duration) {
        let _proc_lock = PIDFILE_OP_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let Ok(link_meta) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if !link_meta.file_type().is_file() {
            return;
        }

        #[cfg(unix)]
        if file_identity(&link_meta) != self.identity {
            return;
        }

        let Ok(mut file) = OpenOptions::new().read(true).open(&self.path) else {
            return;
        };

        if let Err(err) = try_lock_bounded(&file, lock_timeout) {
            warn!(
                "Skipping pidfile cleanup for {}: failed to acquire lock within {:?}: {err}",
                self.path.display(),
                lock_timeout
            );
            return;
        }

        #[cfg(unix)]
        {
            let Ok(current_meta) = fs::symlink_metadata(&self.path) else {
                return;
            };
            if !current_meta.file_type().is_file() || file_identity(&current_meta) != self.identity
            {
                return;
            }
        }

        let mut contents = String::new();
        if file.read_to_string(&mut contents).is_err() {
            return;
        }
        if contents.trim().parse::<u32>().ok() != Some(self.pid) {
            return;
        }

        // On Windows, release the open handle before removing the file; the
        // process-wide lock still serializes overlapping in-process guards.
        #[cfg(not(unix))]
        drop(file);

        if let Err(err) = fs::remove_file(&self.path)
            && err.kind() != ErrorKind::NotFound
        {
            warn!("Failed to remove pidfile {}: {err}", self.path.display());
        }
    }
}

impl Drop for PidFileGuard {
    fn drop(&mut self) {
        self.cleanup_with_timeout(LOCK_TIMEOUT);
    }
}

fn try_lock_bounded(file: &File, timeout: Duration) -> std::result::Result<(), TryLockError> {
    let deadline = Instant::now() + timeout;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(TryLockError::WouldBlock);
                }
                let remaining = deadline.saturating_duration_since(now);
                thread::sleep(remaining.min(LOCK_POLL_INTERVAL));
            }
            Err(err) => return Err(err),
        }
    }
}

fn next_nonce() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    nanos ^ seq.rotate_left(17)
}

fn temp_candidate_path(
    path: &Path,
    file_name: &str,
    pid: u32,
    nonce: u64,
    attempt: usize,
) -> PathBuf {
    let tmp_name = format!(".{file_name}.{pid}.{nonce:016x}.{attempt}.tmp");
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

fn create_temp_pidfile(
    path: &Path,
    file_name: &str,
    pid: u32,
    nonce: u64,
) -> Result<(PathBuf, File)> {
    let content = format!("{pid}\n");

    for attempt in 0..MAX_TEMP_ATTEMPTS {
        let tmp_path = temp_candidate_path(path, file_name, pid, nonce, attempt);
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o644);
        }

        match opts.open(&tmp_path) {
            Ok(mut file) => {
                if let Err(err) = file
                    .write_all(content.as_bytes())
                    .and_then(|()| file.flush())
                {
                    drop(file);
                    let _ = fs::remove_file(&tmp_path);
                    return Err(err).with_context(|| {
                        format!("write temporary pidfile {}", tmp_path.display())
                    });
                }
                return Ok((tmp_path, file));
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("create temporary pidfile {}", tmp_path.display()));
            }
        }
    }

    bail!(
        "failed to create a unique temporary pidfile for {} after {MAX_TEMP_ATTEMPTS} attempts",
        path.display()
    )
}

#[cfg(unix)]
fn lock_existing_regular_file(path: &Path, timeout: Duration) -> Result<Option<File>> {
    use std::os::unix::fs::OpenOptionsExt;

    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("inspect existing pidfile {}", path.display()));
        }
    };
    if !meta.file_type().is_file() {
        return Ok(None);
    }
    // The pathname check above is not enough: another process can swap the
    // entry between the check and this open (a FIFO in an attacker-writable
    // directory would make the read-only open wait for a writer forever).
    // Open nonblocking and without following a swapped-in symlink, then
    // validate the opened descriptor itself.
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| format!("open existing pidfile {}", path.display()));
        }
    };
    if !file.metadata().is_ok_and(|m| m.file_type().is_file()) {
        // Something other than a regular file (e.g. a FIFO) took the path's
        // place; there is nothing to lock and rename will replace it anyway.
        return Ok(None);
    }
    match try_lock_bounded(&file, timeout) {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => {
            bail!(
                "timed out after {timeout:?} waiting for lock on existing pidfile {}",
                path.display()
            );
        }
        Err(TryLockError::Error(err)) => {
            Err(err).with_context(|| format!("lock existing pidfile {}", path.display()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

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
    fn create_temp_pidfile_skips_preexisting_collision_without_overwriting() -> Result<()> {
        let dir = unique_temp_dir("collision")?;
        fs::create_dir_all(&dir)?;
        let pid_path = dir.join("hustsync.manager.pid");
        let nonce = 0x1234_5678_9abc_def0;

        let colliding = temp_candidate_path(&pid_path, "hustsync.manager.pid", 4242, nonce, 0);
        fs::write(&colliding, "do-not-overwrite")?;

        let (created_path, file) =
            create_temp_pidfile(&pid_path, "hustsync.manager.pid", 4242, nonce)?;
        drop(file);

        assert_ne!(created_path, colliding);
        assert_eq!(fs::read_to_string(&colliding)?, "do-not-overwrite");
        assert_eq!(fs::read_to_string(&created_path)?, "4242\n");

        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn overlapping_restart_drop_never_deletes_replacement_pidfile() -> Result<()> {
        let dir = unique_temp_dir("overlap")?;
        let pid_path = dir.join("hustsync.worker.pid");

        for iter in 0..20u32 {
            let old_pid = 10_000 + iter * 2;
            let new_pid = old_pid + 1;
            let old_guard = PidFileGuard::create_with_pid(pid_path.clone(), old_pid)?;

            let barrier = Arc::new(Barrier::new(2));
            let b1 = Arc::clone(&barrier);
            let b2 = Arc::clone(&barrier);
            let path_for_new = pid_path.clone();

            let dropper = thread::spawn(move || {
                b1.wait();
                drop(old_guard);
            });
            let creator = thread::spawn(move || {
                b2.wait();
                PidFileGuard::create_with_pid(path_for_new, new_pid)
            });

            dropper
                .join()
                .map_err(|_| anyhow::anyhow!("dropper thread panicked"))?;
            let new_guard = creator
                .join()
                .map_err(|_| anyhow::anyhow!("creator thread panicked"))??;

            // Regardless of scheduling order, the replacement guard must still
            // own an intact pidfile containing `new_pid` until it is dropped.
            let contents = fs::read_to_string(&pid_path)?;
            assert_eq!(contents, format!("{new_pid}\n"));
            drop(new_guard);
            assert!(!pid_path.exists());
        }

        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn cleanup_returns_promptly_and_preserves_pidfile_when_externally_locked() -> Result<()> {
        let dir = unique_temp_dir("locked")?;
        let pid_path = dir.join("hustsync.manager.pid");
        let guard = PidFileGuard::create_with_pid(pid_path.clone(), 5150)?;

        let external = OpenOptions::new().read(true).write(true).open(&pid_path)?;
        external
            .try_lock()
            .map_err(|err| anyhow::anyhow!("acquire external lock: {err}"))?;

        let started = Instant::now();
        guard.cleanup_with_timeout(Duration::from_millis(50));
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_secs(1),
            "cleanup should be bounded when pidfile is externally locked (took {elapsed:?})"
        );
        assert!(
            pid_path.exists(),
            "pidfile should be preserved when cleanup cannot acquire lock"
        );

        // Release external lock before `guard` drops so cleanup removes the test file.
        drop(external);
        drop(guard);
        assert!(!pid_path.exists());

        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    #[cfg(unix)]
    fn create_does_not_hang_when_existing_pidfile_is_a_fifo() -> Result<()> {
        let dir = unique_temp_dir("fifo")?;
        fs::create_dir_all(&dir)?;
        let pid_path = dir.join("hustsync.manager.pid");

        // Put a FIFO where the pidfile belongs, with no writer connected:
        // the pre-fix read-only open of that path blocked forever before the
        // bounded lock timeout was even reached.
        let fifo_cstr = std::ffi::CString::new(pid_path.as_os_str().to_string_lossy().as_bytes())?;
        if unsafe { libc::mkfifo(fifo_cstr.as_ptr(), 0o644) } != 0 {
            anyhow::bail!("mkfifo failed: {}", std::io::Error::last_os_error());
        }

        let path_for_thread = pid_path.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(PidFileGuard::create(path_for_thread));
        });
        let guard = rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| anyhow::anyhow!("create() hung on a FIFO at the pidfile path"))?
            .context("create should proceed past a FIFO at the pidfile path")?;

        // The FIFO was replaced by the regular pidfile via the rename path.
        let written = fs::read_to_string(&pid_path)?;
        assert_eq!(written, format!("{}\n", std::process::id()));
        drop(guard);
        assert!(!pid_path.exists());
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
