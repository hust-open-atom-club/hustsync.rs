//! Windows Job Objects, one per job: memory limit, whole-tree kill and limit detection.

use std::{
    collections::HashMap,
    io, mem, ptr,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

use hustsync_config_parser::{MemBytes, WorkerCgroupConfig};
use tokio::process::{Child, Command};
use windows_sys::Win32::{
    Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE},
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
        },
        IO::{
            CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED,
            PostQueuedCompletionStatus,
        },
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_JOB_MEMORY,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_ASSOCIATE_COMPLETION_PORT,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectAssociateCompletionPortInformation,
            JobObjectExtendedLimitInformation, SetInformationJobObject, TerminateJobObject,
        },
        SystemServices::JOB_OBJECT_MSG_JOB_MEMORY_LIMIT,
        Threading::{INFINITE, OpenThread, ResumeThread, THREAD_SUSPEND_RESUME},
    },
};

const SHUTDOWN_KEY: usize = 1;

/// Lightweight job object that terminates every assigned descendant when dropped.
#[derive(Debug)]
pub struct KillOnDropJob(HANDLE);

// SAFETY: Win32 job handles are usable across threads; CloseHandle runs only in Drop.
unsafe impl Send for KillOnDropJob {}
// SAFETY: Win32 AssignProcessToJobObject and TerminateJobObject are thread-safe.
unsafe impl Sync for KillOnDropJob {}

impl KillOnDropJob {
    pub fn new() -> io::Result<Self> {
        // SAFETY: plain Win32 calls; handle is owned by `Self` and closed on drop.
        unsafe {
            let job = CreateJobObjectW(ptr::null(), ptr::null());
            if job.is_null() {
                return Err(io::Error::last_os_error());
            }
            let this = Self(job);
            let mut limit: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = mem::zeroed();
            limit.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            check(SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const limit).cast(),
                size_of_u32::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(),
            ))?;
            Ok(this)
        }
    }

    pub fn assign(&self, child: &Child) -> io::Result<()> {
        let Some(proc) = child.raw_handle() else {
            return Ok(());
        };
        // SAFETY: `self.0` stays open while borrowed by `&self`.
        check(unsafe { AssignProcessToJobObject(self.0, proc) })
    }

    pub fn terminate(&self) -> bool {
        // SAFETY: `self.0` stays open while borrowed by `&self`.
        unsafe { TerminateJobObject(self.0, 1) != 0 }
    }
}

impl Drop for KillOnDropJob {
    fn drop(&mut self) {
        // SAFETY: handle is owned exclusively here and closed once.
        unsafe {
            CloseHandle(self.0);
        }
    }
}

/// Job objects of running jobs, keyed by mirror name.
#[derive(Debug, Default)]
pub struct Cgroups {
    jobs: Mutex<HashMap<String, Arc<Job>>>,
}

impl Cgroups {
    #[cfg(test)]
    pub(crate) fn stub(_parent: std::path::PathBuf) -> Self {
        Self::default()
    }

    pub fn init(_cfg: &WorkerCgroupConfig) -> io::Result<Self> {
        Ok(Self::default())
    }

    pub fn init_for_worker(cfg: &WorkerCgroupConfig, _worker_name: &str) -> io::Result<Self> {
        Self::init(cfg)
    }

    /// Creates `name`'s job; the child joins it in `adopt`, right after spawning.
    #[expect(clippy::unused_async, reason = "same signature as the Linux version")]
    pub async fn enter(
        &self,
        name: &str,
        mem: Option<MemBytes>,
        _cmd: &mut Command,
    ) -> io::Result<()> {
        let job = Arc::new(Job::new(mem)?);
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), job);
        Ok(())
    }

    /// Puts the spawned child in `name`'s job; everything it starts afterwards follows.
    pub fn adopt(&self, name: &str, child: &Child) -> io::Result<()> {
        let (Some(job), Some(proc)) = (self.job(name), child.raw_handle()) else {
            return Ok(());
        };
        // SAFETY: `Arc<Job>` keeps `job.job` open across the Win32 call.
        check(unsafe { AssignProcessToJobObject(job.job, proc) })
    }

    /// Ends every process in `name`'s job at once; returns whether termination succeeded.
    pub fn kill(&self, name: &str) -> bool {
        self.job(name).is_some_and(|job| {
            // SAFETY: `Arc<Job>` keeps `job.job` open across the Win32 call.
            unsafe { TerminateJobObject(job.job, 1) != 0 }
        })
    }

    /// Drops `name`'s job, killing leftovers; returns whether it hit its memory limit.
    #[expect(clippy::unused_async, reason = "same signature as the Linux version")]
    pub async fn finish(&self, name: &str) -> io::Result<bool> {
        let job = self
            .jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        Ok(job.is_some_and(|j| j.hit_limit()))
    }

    fn job(&self, name: &str) -> Option<Arc<Job>> {
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }
}

/// A job object and the completion port it reports limit hits to.
#[derive(Debug)]
struct Job {
    job: HANDLE,
    port: HANDLE,
    hit: Arc<AtomicBool>,
    watcher: Option<thread::JoinHandle<()>>,
}

// SAFETY: kernel handles are usable from any thread.
unsafe impl Send for Job {}
// SAFETY: Job handles are Win32 kernel handles; concurrent Assign/Terminate calls are thread-safe and Drop joins the watcher before CloseHandle.
unsafe impl Sync for Job {}

impl Job {
    fn new(mem: Option<MemBytes>) -> io::Result<Self> {
        // SAFETY: plain Win32 calls; every handle is owned by `Job` and closed on drop after watcher exit.
        unsafe {
            let job = CreateJobObjectW(ptr::null(), ptr::null());
            if job.is_null() {
                return Err(io::Error::last_os_error());
            }
            let port = CreateIoCompletionPort(INVALID_HANDLE_VALUE, ptr::null_mut(), 0, 1);
            if port.is_null() {
                let err = io::Error::last_os_error();
                CloseHandle(job);
                return Err(err);
            }
            let hit = Arc::new(AtomicBool::new(false));
            let mut this = Self {
                job,
                port,
                hit: Arc::clone(&hit),
                watcher: None,
            };

            let mut limit: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = mem::zeroed();
            limit.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if let Some(m) = mem {
                limit.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
                limit.JobMemoryLimit = usize::try_from(m.0).unwrap_or(usize::MAX);
            }
            check(SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const limit).cast(),
                size_of_u32::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(),
            ))?;

            let assoc = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
                CompletionKey: ptr::null_mut(),
                CompletionPort: port,
            };
            check(SetInformationJobObject(
                job,
                JobObjectAssociateCompletionPortInformation,
                (&raw const assoc).cast(),
                size_of_u32::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>(),
            ))?;

            if mem.is_some() {
                let job_addr = job as usize;
                let port_addr = port as usize;
                let watcher = thread::Builder::new()
                    .name("hustsync-job-oom".into())
                    .spawn(move || {
                        let job_h = job_addr as HANDLE;
                        let port_h = port_addr as HANDLE;
                        loop {
                            let (mut msg, mut key, mut ov) =
                                (0u32, 0usize, ptr::null_mut::<OVERLAPPED>());
                            // SAFETY: `Drop` posts `SHUTDOWN_KEY` and joins this thread before closing either handle.
                            let ok = GetQueuedCompletionStatus(
                                port_h, &mut msg, &mut key, &mut ov, INFINITE,
                            );
                            if ok == 0 || key == SHUTDOWN_KEY {
                                break;
                            }
                            if msg == JOB_OBJECT_MSG_JOB_MEMORY_LIMIT {
                                hit.store(true, Ordering::Release);
                                let _ = TerminateJobObject(job_h, 1);
                                break;
                            }
                        }
                    })?;
                this.watcher = Some(watcher);
            }
            Ok(this)
        }
    }

    /// Whether the job reported hitting its memory limit.
    fn hit_limit(&self) -> bool {
        if self.watcher.is_some() {
            return self.hit.load(Ordering::Acquire);
        }
        let (mut msg, mut key, mut ov) = (0u32, 0usize, ptr::null_mut::<OVERLAPPED>());
        // SAFETY: the port is open; a zero timeout only drains messages already queued.
        while unsafe { GetQueuedCompletionStatus(self.port, &mut msg, &mut key, &mut ov, 0) } != 0 {
            if msg == JOB_OBJECT_MSG_JOB_MEMORY_LIMIT {
                self.hit.store(true, Ordering::Release);
                return true;
            }
        }
        self.hit.load(Ordering::Acquire)
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // SAFETY: stop and join the watcher thread before closing either kernel handle.
        unsafe {
            if let Some(watcher) = self.watcher.take() {
                let _ = PostQueuedCompletionStatus(self.port, 0, SHUTDOWN_KEY, ptr::null_mut());
                let _ = watcher.join();
            }
            CloseHandle(self.job);
            CloseHandle(self.port);
        }
    }
}

fn check(ok: i32) -> io::Result<()> {
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn size_of_u32<T>() -> u32 {
    u32::try_from(mem::size_of::<T>()).unwrap_or(u32::MAX)
}

/// Resumes threads of a process spawned with `CREATE_SUSPENDED` after job assignment.
pub fn resume_process(pid: u32) -> io::Result<()> {
    // SAFETY: snapshot handle is checked against `INVALID_HANDLE_VALUE` and closed before return.
    let snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snap == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let mut entry = THREADENTRY32 {
        dwSize: size_of_u32::<THREADENTRY32>(),
        ..unsafe { mem::zeroed() }
    };
    let mut ok = unsafe { Thread32First(snap, &raw mut entry) };
    let mut resumed = false;
    while ok != 0 {
        if entry.th32OwnerProcessID == pid {
            let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if !thread.is_null() {
                let prev = unsafe { ResumeThread(thread) };
                unsafe { CloseHandle(thread) };
                if prev == u32::MAX {
                    let err = io::Error::last_os_error();
                    unsafe { CloseHandle(snap) };
                    return Err(err);
                }
                resumed = true;
            }
        }
        ok = unsafe { Thread32Next(snap, &raw mut entry) };
    }
    unsafe { CloseHandle(snap) };
    if resumed {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("no thread found for suspended process {pid}"),
        ))
    }
}
