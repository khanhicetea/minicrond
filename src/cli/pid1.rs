//! Built-in PID 1 init shim for containers running `minicrond` directly as PID 1.
//!
//! Ported from `cmd/minicrond/pid1.go`.
//!
//! When `minicrond` starts as PID 1 of a PID namespace, the kernel reparents all
//! orphaned processes to PID 1 and suppresses default signal termination for it.
//! Reaping with `waitpid(-1)` inside the daemon would race child management, so
//! PID 1 instead re-execs the daemon as its sole direct child (`MINICROND_INIT_CHILD=1`),
//! forwards lifecycle signals, reaps all zombies, and exits with the daemon's status
//! after giving any leftover escaped processes a short grace period.

use std::ffi::OsStr;
use std::io;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Environment variable marking the daemon child launched by the PID 1 shim.
const PID1_CHILD_ENV: &str = "MINICROND_INIT_CHILD";

/// Setting `MINICROND_INIT=0` disables the built-in PID 1 shim (e.g. under `tini`).
const PID1_ENV: &str = "MINICROND_INIT";

/// Grace period given to leftover processes in the namespace after the daemon exits.
const LEFTOVER_GRACE: Duration = Duration::from_secs(2);

/// Signals forwarded unchanged to the daemon child.
const FORWARDED_SIGNALS: &[libc::c_int] = &[
    libc::SIGTERM,
    libc::SIGINT,
    libc::SIGHUP,
    libc::SIGQUIT,
    libc::SIGUSR1,
    libc::SIGUSR2,
];

/// No-op signal handler installed while signals are blocked.
///
/// On Linux, a PID 1 process (`SIGNAL_UNKILLABLE`) drops signals whose disposition
/// is `SIG_DFL` before queuing them—even when blocked—so installing a caught
/// handler is required for `sigwaitinfo`/`sigtimedwait` to receive `SIGTERM` etc.
/// Because the signals remain blocked in PID 1, this handler never executes, and
/// `execve` resets caught handlers back to `SIG_DFL` in the child.
extern "C" fn noop_signal_handler(_sig: libc::c_int) {}

/// Reports whether this process should act as the container PID 1 init:
/// it is PID 1 in its namespace, is running the daemon, and was not told otherwise.
pub fn want_pid1_init(args: &[String]) -> bool {
    let pid = unsafe { libc::getpid() };
    let child_env = std::env::var_os(PID1_CHILD_ENV);
    let init_env = std::env::var_os(PID1_ENV);
    want_pid1_init_with(pid, child_env.as_deref(), init_env.as_deref(), args)
}

fn want_pid1_init_with(
    pid: libc::pid_t,
    child_env: Option<&OsStr>,
    init_env: Option<&OsStr>,
    args: &[String],
) -> bool {
    if pid != 1 {
        return false;
    }
    if child_env.is_some_and(|v| !v.is_empty()) {
        return false;
    }
    if init_env == Some(OsStr::new("0")) {
        return false;
    }
    args.is_empty() || args[0] == "daemon"
}

/// Runs the minimal PID 1 init loop and returns the daemon's exit code.
pub fn run_pid1_init(args: &[String]) -> i32 {
    let mut all_mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut chld_mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut old_mask: libc::sigset_t = unsafe { std::mem::zeroed() };

    unsafe {
        libc::sigemptyset(&mut all_mask);
        for &sig in FORWARDED_SIGNALS {
            libc::sigaddset(&mut all_mask, sig);
        }
        libc::sigaddset(&mut all_mask, libc::SIGCHLD);

        libc::sigemptyset(&mut chld_mask);
        libc::sigaddset(&mut chld_mask, libc::SIGCHLD);

        // Block all handled signals before installing handlers and spawning the
        // child so no signal or early SIGCHLD can be lost.
        if libc::sigprocmask(libc::SIG_BLOCK, &all_mask, &mut old_mask) != 0 {
            eprintln!(
                "pid 1: blocking signals failed: {}",
                io::Error::last_os_error()
            );
            return 1;
        }

        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = noop_signal_handler as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;

        for &sig in FORWARDED_SIGNALS {
            let _ = libc::sigaction(sig, &sa, std::ptr::null_mut());
        }
        let _ = libc::sigaction(libc::SIGCHLD, &sa, std::ptr::null_mut());
    }

    // Prefer the resolved executable path so the daemon keeps its process name;
    // `/proc/self/exe` still works if the binary was replaced since startup.
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("/proc/self/exe"));
    let mut cmd = Command::new(&exe);
    if let Some(arg0) = std::env::args_os().next() {
        cmd.arg0(arg0);
    }
    cmd.args(args)
        .env(PID1_CHILD_ENV, "1")
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    // Restore signal dispositions and mask in the child before exec so the
    // daemon inherits normal unblocked signal handling.
    unsafe {
        cmd.pre_exec(move || {
            let mut dfl: libc::sigaction = std::mem::zeroed();
            dfl.sa_sigaction = libc::SIG_DFL;
            libc::sigemptyset(&mut dfl.sa_mask);
            dfl.sa_flags = 0;
            for &sig in FORWARDED_SIGNALS {
                let _ = libc::sigaction(sig, &dfl, std::ptr::null_mut());
            }
            let _ = libc::sigaction(libc::SIGCHLD, &dfl, std::ptr::null_mut());

            if libc::sigprocmask(libc::SIG_SETMASK, &old_mask, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("pid 1: starting the daemon failed: {err}");
            return 1;
        }
    };
    let daemon_pid = child.id() as libc::pid_t;

    loop {
        let sig = unsafe { libc::sigwaitinfo(&all_mask, std::ptr::null_mut()) };
        if sig < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            eprintln!("pid 1: waiting for signal failed: {err}");
            continue;
        }

        if sig == libc::SIGCHLD {
            if let Some(code) = reap_all(daemon_pid) {
                stop_leftovers(&chld_mask);
                return code;
            }
        } else if unsafe { libc::kill(daemon_pid, sig) } != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                eprintln!(
                    "pid 1: forwarding signal failed: signal={} error={err}",
                    signal_name(sig)
                );
            }
        }
    }
}

/// Sends `SIGTERM` to every remaining process in the namespace and reaps them
/// for at most [`LEFTOVER_GRACE`] so they can flush state before PID 1 exits.
fn stop_leftovers(chld_mask: &libc::sigset_t) {
    if unsafe { libc::kill(-1, libc::SIGTERM) } != 0
        && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    {
        return; // nothing left
    }

    let deadline = Instant::now() + LEFTOVER_GRACE;
    loop {
        reap_all(-1);
        if unsafe { libc::kill(-1, 0) } != 0
            && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
        {
            return;
        }

        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return;
        };
        if remaining.is_zero() {
            return;
        }

        let ts = libc::timespec {
            tv_sec: remaining.as_secs().min(i64::MAX as u64) as _,
            tv_nsec: remaining.subsec_nanos() as libc::c_long,
        };
        let ret = unsafe { libc::sigtimedwait(chld_mask, std::ptr::null_mut(), &ts) };
        if ret < 0 {
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return,
                _ => return,
            }
        }
    }
}

/// Reaps every exited child without blocking. Returns `Some(exit_code)` once
/// `daemon_pid` itself has been reaped.
pub(crate) fn reap_all(daemon_pid: libc::pid_t) -> Option<i32> {
    let mut daemon_code: Option<i32> = None;
    loop {
        let mut status: libc::c_int = 0;
        let pid = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if pid < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return daemon_code;
        }
        if pid == 0 {
            return daemon_code;
        }
        if pid != daemon_pid {
            continue; // an orphan: reaping it is the whole point
        }

        let code = if libc::WIFEXITED(status) {
            libc::WEXITSTATUS(status)
        } else if libc::WIFSIGNALED(status) {
            let sig = libc::WTERMSIG(status);
            eprintln!("minicrond: daemon terminated by {}", signal_name(sig));
            128 + sig
        } else {
            1
        };
        daemon_code = Some(code);
    }
}

/// Formats a signal number identically to Go's `syscall.Signal.String()` on Linux.
pub(crate) fn signal_name(sig: libc::c_int) -> String {
    let name = match sig {
        libc::SIGHUP => "hangup",
        libc::SIGINT => "interrupt",
        libc::SIGQUIT => "quit",
        libc::SIGILL => "illegal instruction",
        libc::SIGTRAP => "trace/breakpoint trap",
        libc::SIGABRT => "aborted",
        libc::SIGBUS => "bus error",
        libc::SIGFPE => "floating point exception",
        libc::SIGKILL => "killed",
        libc::SIGUSR1 => "user defined signal 1",
        libc::SIGSEGV => "segmentation fault",
        libc::SIGUSR2 => "user defined signal 2",
        libc::SIGPIPE => "broken pipe",
        libc::SIGALRM => "alarm clock",
        libc::SIGTERM => "terminated",
        libc::SIGSTKFLT => "stack fault",
        libc::SIGCHLD => "child exited",
        libc::SIGCONT => "continued",
        libc::SIGSTOP => "stopped (signal)",
        libc::SIGTSTP => "stopped",
        libc::SIGTTIN => "stopped (tty input)",
        libc::SIGTTOU => "stopped (tty output)",
        libc::SIGURG => "urgent I/O condition",
        libc::SIGXCPU => "CPU time limit exceeded",
        libc::SIGXFSZ => "file size limit exceeded",
        libc::SIGVTALRM => "virtual timer expired",
        libc::SIGPROF => "profiling timer expired",
        libc::SIGWINCH => "window changed",
        libc::SIGIO => "I/O possible",
        libc::SIGPWR => "power failure",
        libc::SIGSYS => "bad system call",
        _ => return format!("signal {sig}"),
    };
    name.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn want_pid1_init_outside_pid1_is_false() {
        for args in [
            vec![],
            vec!["daemon".to_string()],
            vec!["status".to_string()],
        ] {
            assert!(
                !want_pid1_init(&args),
                "want_pid1_init({args:?}) = true outside PID 1"
            );
        }
    }

    #[test]
    fn want_pid1_init_with_matrix() {
        let empty: Vec<String> = vec![];
        let daemon = vec!["daemon".to_string(), "--config".to_string(), "a".to_string()];
        let status = vec!["status".to_string()];

        // PID 1, no env overrides, empty or daemon args -> true.
        assert!(want_pid1_init_with(1, None, None, &empty));
        assert!(want_pid1_init_with(1, None, None, &daemon));
        assert!(want_pid1_init_with(
            1,
            Some(OsStr::new("")),
            Some(OsStr::new("1")),
            &daemon
        ));

        // Non-daemon subcommand -> false.
        assert!(!want_pid1_init_with(1, None, None, &status));

        // Not PID 1 -> false.
        assert!(!want_pid1_init_with(42, None, None, &empty));
        assert!(!want_pid1_init_with(42, None, None, &daemon));

        // MINICROND_INIT_CHILD set -> false.
        assert!(!want_pid1_init_with(
            1,
            Some(OsStr::new("1")),
            None,
            &daemon
        ));

        // MINICROND_INIT=0 -> false.
        assert!(!want_pid1_init_with(
            1,
            None,
            Some(OsStr::new("0")),
            &daemon
        ));
    }

    #[test]
    fn signal_name_matches_linux_descriptions() {
        assert_eq!(signal_name(libc::SIGTERM), "terminated");
        assert_eq!(signal_name(libc::SIGINT), "interrupt");
        assert_eq!(signal_name(libc::SIGHUP), "hangup");
        assert_eq!(signal_name(libc::SIGQUIT), "quit");
        assert_eq!(signal_name(libc::SIGKILL), "killed");
        assert_eq!(signal_name(libc::SIGUSR1), "user defined signal 1");
        assert_eq!(signal_name(libc::SIGUSR2), "user defined signal 2");
        assert_eq!(signal_name(99), "signal 99");
    }

    #[test]
    fn reap_all_reports_daemon_status_and_reaps_others() {
        let orphan = Command::new("/bin/true").spawn().expect("spawn /bin/true");
        let orphan_pid = orphan.id() as libc::pid_t;
        let daemon = Command::new("/bin/sh")
            .args(["-c", "exit 7"])
            .spawn()
            .expect("spawn /bin/sh");
        let daemon_pid = daemon.id() as libc::pid_t;

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut got = None;
        while got.is_none() && Instant::now() < deadline {
            got = reap_all(daemon_pid);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(got, Some(7), "expected daemon exit code 7");

        // Orphan should also have been reaped by reap_all (waitpid returns -1 ECHILD or 0).
        let mut status: libc::c_int = 0;
        let pid = unsafe { libc::waitpid(orphan_pid, &mut status, libc::WNOHANG) };
        assert!(pid <= 0, "the other child was left unreaped (pid={pid})");

        // Test daemon killed by signal.
        let killed = Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .expect("spawn /bin/sleep");
        let killed_pid = killed.id() as libc::pid_t;
        unsafe {
            libc::kill(killed_pid, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut sig_code = None;
        while sig_code.is_none() && Instant::now() < deadline {
            sig_code = reap_all(killed_pid);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(sig_code, Some(128 + libc::SIGTERM));
    }
}
