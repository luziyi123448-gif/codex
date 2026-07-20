use super::*;

use std::io::Read;
use std::io::Write;
use std::os::windows::process::CommandExt;
use std::path::Path;
use std::process::Child;
use std::sync::atomic::AtomicUsize;
use std::thread::sleep;

use windows_sys::Win32::System::Console::GetConsoleWindow;
use windows_sys::Win32::System::Threading::GetExitCodeProcess;
use windows_sys::Win32::System::Threading::PROCESS_QUERY_LIMITED_INFORMATION;

const HELPER_ROLE_ENV: &str = "CODEX_EXEC_SERVER_WINDOWS_JOB_TEST_ROLE";
const HELPER_PID_FILE_ENV: &str = "CODEX_EXEC_SERVER_WINDOWS_JOB_TEST_PID_FILE";
const HELPER_PARENT_STATUS_FILE_ENV: &str = "CODEX_EXEC_SERVER_WINDOWS_JOB_TEST_PARENT_STATUS_FILE";
const HELPER_TEST_NAME: &str = "windows_job::tests::windows_job_helper_process";
const STILL_ACTIVE: u32 = 259;
const TEST_TIMEOUT: Duration = Duration::from_secs(3);

#[test]
fn error_164_trips_process_creation_breaker_without_more_attempts() {
    let breaker = ProcessCreationCircuitBreaker::new();
    let attempts = AtomicUsize::new(0);

    for attempt in 1..=2 {
        breaker
            .run(|| {
                attempts.fetch_add(1, Ordering::Relaxed);
                Ok(attempt)
            })
            .expect("initial process creation should succeed");
    }
    let error = breaker
        .run(|| {
            attempts.fetch_add(1, Ordering::Relaxed);
            Err::<(), _>(io::Error::from_raw_os_error(ERROR_MAX_THRDS_REACHED))
        })
        .expect_err("third process creation should inject error 164");
    assert_eq!(error.raw_os_error(), Some(ERROR_MAX_THRDS_REACHED));

    let error = breaker
        .run(|| {
            attempts.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
        .expect_err("breaker must stop later helper creation");
    assert_eq!(error.raw_os_error(), Some(ERROR_MAX_THRDS_REACHED));
    assert_eq!(attempts.load(Ordering::Relaxed), 3);
}

#[test]
fn closing_job_reaps_parent_and_child_processes() {
    let tempdir = tempfile::tempdir().expect("temporary directory should be created");
    let child_pid_file = tempdir.path().join("child.pid");
    let parent_status_file = tempdir.path().join("parent.status");
    let taskkill_attempts_before = taskkill_attempt_count();
    let mut parent = helper_command("parent")
        .env(HELPER_PID_FILE_ENV, &child_pid_file)
        .env(HELPER_PARENT_STATUS_FILE_ENV, &parent_status_file)
        .stdin(Stdio::piped())
        .spawn()
        .expect("parent helper should start");
    let parent_pid = parent.id();
    let job = WindowsJob::assign_process(parent_pid).expect("parent should be assigned to job");

    parent
        .stdin
        .take()
        .expect("parent stdin should be piped")
        .write_all(b"1")
        .expect("parent helper should receive spawn signal");
    let child_pid = wait_for_pid_file(&child_pid_file);
    let parent_has_console = wait_for_status_file(&parent_status_file);
    let child_has_console = wait_for_status_file(&child_pid_file.with_extension("console"));
    let child_handle = open_process_for_query(child_pid);

    assert!(
        parent
            .try_wait()
            .expect("parent status should be readable")
            .is_none(),
        "parent helper should be running before job close"
    );
    assert!(
        process_is_active(&child_handle),
        "child helper should be running before job close"
    );
    assert!(
        !parent_has_console,
        "parent helper must not create a console window"
    );
    assert!(
        !child_has_console,
        "child helper must not create a console window"
    );

    drop(job);

    wait_for_child_exit(&mut parent, parent_pid);
    wait_for_handle_exit(&child_handle, child_pid);
    assert_eq!(taskkill_attempt_count(), taskkill_attempts_before);
}

#[test]
#[ignore = "spawned only as a short-lived process-tree test helper"]
fn windows_job_helper_process() {
    match std::env::var(HELPER_ROLE_ENV).as_deref() {
        Ok("parent") => {
            let mut signal = [0_u8; 1];
            std::io::stdin()
                .read_exact(&mut signal)
                .expect("parent helper should receive spawn signal");
            let parent_status_file = std::env::var_os(HELPER_PARENT_STATUS_FILE_ENV)
                .expect("parent helper should receive status file path");
            std::fs::write(parent_status_file, has_console_window().to_string())
                .expect("parent helper should publish console status");
            let child = helper_command("child")
                .spawn()
                .expect("child helper should start");
            let pid_file = std::env::var_os(HELPER_PID_FILE_ENV)
                .expect("parent helper should receive pid file path");
            std::fs::write(pid_file, child.id().to_string())
                .expect("parent helper should publish child pid");
            wait_forever(child);
        }
        Ok("child") => {
            let pid_file = std::env::var_os(HELPER_PID_FILE_ENV)
                .expect("child helper should receive pid file path");
            std::fs::write(
                Path::new(&pid_file).with_extension("console"),
                has_console_window().to_string(),
            )
            .expect("child helper should publish console status");
            loop {
                sleep(Duration::from_secs(60));
            }
        }
        role => panic!("unexpected Windows Job helper role: {role:?}"),
    }
}

fn helper_command(role: &str) -> Command {
    let mut command =
        Command::new(std::env::current_exe().expect("test executable should resolve"));
    command
        .args(["--exact", HELPER_TEST_NAME, "--ignored", "--nocapture"])
        .env(HELPER_ROLE_ENV, role)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW);
    command
}

fn wait_for_pid_file(path: &Path) -> u32 {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        if let Ok(pid) = std::fs::read_to_string(path).and_then(|text| {
            text.parse()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        }) {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "child pid file should be written"
        );
        sleep(Duration::from_millis(10));
    }
}

fn wait_for_status_file(path: &Path) -> bool {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        if let Ok(status) = std::fs::read_to_string(path).and_then(|text| {
            text.parse()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        }) {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "helper status file should be written"
        );
        sleep(Duration::from_millis(10));
    }
}

fn has_console_window() -> bool {
    unsafe { GetConsoleWindow() != 0 }
}

fn open_process_for_query(pid: u32) -> OwnedHandle {
    OwnedHandle::new(unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) })
        .unwrap_or_else(|error| panic!("process {pid} should be open for query: {error}"))
}

fn process_is_active(process: &OwnedHandle) -> bool {
    let mut exit_code = 0;
    let queried = unsafe { GetExitCodeProcess(process.raw(), &mut exit_code) };
    assert_ne!(queried, 0, "process exit code should be readable");
    exit_code == STILL_ACTIVE
}

fn wait_for_child_exit(child: &mut Child, pid: u32) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
        if child
            .try_wait()
            .expect("parent status should be readable")
            .is_some()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "parent process {pid} should exit"
        );
        sleep(Duration::from_millis(10));
    }
}

fn wait_for_handle_exit(process: &OwnedHandle, pid: u32) {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while process_is_active(process) {
        assert!(Instant::now() < deadline, "child process {pid} should exit");
        sleep(Duration::from_millis(10));
    }
}

fn wait_forever(_child: Child) -> ! {
    loop {
        sleep(Duration::from_secs(60));
    }
}
