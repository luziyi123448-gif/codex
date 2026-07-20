use std::io;
use std::process::Command;
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use windows_sys::Win32::Foundation::CloseHandle;
use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
use windows_sys::Win32::System::JobObjects::CreateJobObjectW;
use windows_sys::Win32::System::JobObjects::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
use windows_sys::Win32::System::JobObjects::JOBOBJECT_EXTENDED_LIMIT_INFORMATION;
use windows_sys::Win32::System::JobObjects::JobObjectExtendedLimitInformation;
use windows_sys::Win32::System::JobObjects::SetInformationJobObject;
use windows_sys::Win32::System::JobObjects::TerminateJobObject;
use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
use windows_sys::Win32::System::Threading::OpenProcess;
use windows_sys::Win32::System::Threading::PROCESS_SET_QUOTA;
use windows_sys::Win32::System::Threading::PROCESS_TERMINATE;

const ERROR_MAX_THRDS_REACHED: i32 = 164;
const TASKKILL_TIMEOUT: Duration = Duration::from_secs(2);
static TASKKILL_GATE: Mutex<()> = Mutex::new(());
static PROCESS_CREATION_BREAKER: ProcessCreationCircuitBreaker =
    ProcessCreationCircuitBreaker::new();
#[cfg(test)]
static TASKKILL_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

struct ProcessCreationCircuitBreaker {
    tripped: AtomicBool,
}

impl ProcessCreationCircuitBreaker {
    const fn new() -> Self {
        Self {
            tripped: AtomicBool::new(false),
        }
    }

    fn run<T>(&self, create: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        if self.tripped.load(Ordering::Acquire) {
            return Err(io::Error::from_raw_os_error(ERROR_MAX_THRDS_REACHED));
        }
        match create() {
            Err(error) if error.raw_os_error() == Some(ERROR_MAX_THRDS_REACHED) => {
                if !self.tripped.swap(true, Ordering::AcqRel) {
                    tracing::warn!(
                        "Windows process creation reached error 164; disabling new cleanup helpers"
                    );
                }
                Err(error)
            }
            result => result,
        }
    }
}

struct OwnedHandle(HANDLE);

impl OwnedHandle {
    fn new(handle: HANDLE) -> io::Result<Self> {
        if handle == 0 || handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(handle))
        }
    }

    fn raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        if self.0 != 0 && self.0 != INVALID_HANDLE_VALUE {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

/// Owns a Windows Job Object that terminates its process tree when dropped.
pub struct WindowsJob {
    handle: OwnedHandle,
}

impl WindowsJob {
    /// Create a kill-on-close job and assign the process identified by `pid`.
    pub fn assign_process(pid: u32) -> io::Result<Self> {
        let job =
            OwnedHandle::new(unsafe { CreateJobObjectW(std::ptr::null_mut(), std::ptr::null()) })?;
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let configured = unsafe {
            SetInformationJobObject(
                job.raw(),
                JobObjectExtendedLimitInformation,
                &mut limits as *mut _ as *mut _,
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if configured == 0 {
            return Err(io::Error::last_os_error());
        }

        let process = OwnedHandle::new(unsafe {
            OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid)
        })?;
        if unsafe { AssignProcessToJobObject(job.raw(), process.raw()) } == 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(Self { handle: job })
    }

    /// Terminate every process currently assigned to the job.
    pub fn terminate(&self) -> io::Result<()> {
        if unsafe { TerminateJobObject(self.handle.raw(), 1) } == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
}

/// Run the legacy taskkill fallback at most one-at-a-time and with a bounded wait.
/// A Windows error 164 trips a process-wide breaker so cleanup cannot amplify resource pressure.
pub fn taskkill_process_tree(pid: u32) -> io::Result<bool> {
    #[cfg(test)]
    TASKKILL_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    let _single_flight = TASKKILL_GATE.try_lock().map_err(|_| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "another taskkill cleanup helper is already running",
        )
    })?;
    let pid = pid.to_string();
    let mut child = PROCESS_CREATION_BREAKER.run(|| {
        use std::os::windows::process::CommandExt;

        Command::new("taskkill")
            .args(["/PID", pid.as_str(), "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()
    })?;
    let deadline = Instant::now() + TASKKILL_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status.success());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "taskkill cleanup helper timed out",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(test)]
fn taskkill_attempt_count() -> usize {
    TASKKILL_ATTEMPTS.load(Ordering::Relaxed)
}

#[cfg(test)]
#[path = "windows_job_tests.rs"]
mod tests;
