//! Daemon composition root, lifecycle management, locking, hot reload,
//! alert channel management, deferred alert parking, maintenance loops,
//! disk budget enforcement, and staged shutdown.
//!
//! Ported from Go's `internal/daemon/` (`daemon.go`, `alert_channels.go`,
//! `alert_park.go`, `diskbudget.go`) and daemon runtime bootstrap in
//! `cmd/minicrond/main.go`.

use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::future::Future;
use std::io::{self, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, FixedOffset, LocalResult, NaiveDate, Offset, TimeZone, Utc};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::alerts::{self, AlertRecord};
use crate::api::{self, AlertMutationError, AlertTestError, ServerHooks};
use crate::config::{self, Config};
use crate::cron;
use crate::executor;
use crate::logdb::LogDb;
use crate::logstore::{self, Store as LogStore};
use crate::model::{self, AlertChannel, Definition};
use crate::profile::Profile;
use crate::scheduler::Scheduler;
use crate::sqlite;
use crate::store::{AlertUpdate, RetentionCandidate, Store};
use crate::supervisor::Supervisor;
use crate::{log_error, log_info, log_warn};
use crate::tz::Zone;

// ============================================================================
// Constants
// ============================================================================

/// Cooldown between log disk-budget passes.
const DEFAULT_DISK_CHECK_COOLDOWN: Duration = Duration::from_secs(10);

/// Bound on waiting for the reload lock and reading the definitions in one
/// post-commit reconcile attempt (Go's `reconcileAttemptTimeout`).
const RECONCILE_PREPARE_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum alert delivery observations parked while awaiting deferred run rows (ADR-16).
const MAX_PARKED_ALERTS: usize = 256;

/// Retention page size per definition query.
const RETENTION_PAGE_SIZE: usize = 128;

// ============================================================================
// CLI Entrypoint
// ============================================================================

/// Runs the minicrond daemon from the CLI with a CPU-affinity- and
/// profile-aware Tokio runtime and Unix signal handlers (`SIGINT`, `SIGTERM`,
/// `SIGQUIT`, `SIGHUP`).
pub fn run_daemon_cli(config_path: PathBuf, data_dir: PathBuf) -> Result<(), String> {
    let profile = Profile::from_env()?;
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let rt = if profile.force_current_thread() || cpus <= 1 {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(profile.main_max_blocking_threads(cpus))
            .thread_stack_size(profile.thread_stack_size())
            .thread_keep_alive(profile.main_thread_keep_alive(cpus))
            .build()
            .map_err(|e| format!("build tokio runtime: {e}"))?
    } else {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(cpus.min(4))
            .max_blocking_threads(profile.main_max_blocking_threads(cpus))
            .thread_stack_size(profile.thread_stack_size())
            .thread_keep_alive(profile.main_thread_keep_alive(cpus))
            .enable_all()
            .build()
            .map_err(|e| format!("build tokio runtime: {e}"))?
    };

    let res = rt.block_on(run_daemon_with_signals(config_path, data_dir, profile));
    // Dropping the runtime waits without limit for blocking calls. One that is
    // stuck in a stalled disk has used up the shutdown budget already.
    rt.shutdown_timeout(profile.runtime_shutdown_timeout());
    res
}

async fn run_daemon_with_signals(
    config_path: PathBuf,
    data_dir: PathBuf,
    profile: Profile,
) -> Result<(), String> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sig_int = signal(SignalKind::interrupt())
        .map_err(|e| format!("register SIGINT handler: {e}"))?;
    let mut sig_term = signal(SignalKind::terminate())
        .map_err(|e| format!("register SIGTERM handler: {e}"))?;
    let mut sig_quit = signal(SignalKind::quit())
        .map_err(|e| format!("register SIGQUIT handler: {e}"))?;
    let mut sig_hup = signal(SignalKind::hangup())
        .map_err(|e| format!("register SIGHUP handler: {e}"))?;

    let cancel = CancellationToken::new();
    let daemon = Daemon::new_with_profile(config_path, data_dir, profile);

    let stop_cancel = cancel.clone();
    let stop_task = tokio::spawn(async move {
        tokio::select! {
            _ = stop_cancel.cancelled() => {}
            _ = sig_int.recv() => { stop_cancel.cancel(); }
            _ = sig_term.recv() => { stop_cancel.cancel(); }
            _ = sig_quit.recv() => { stop_cancel.cancel(); }
        }
    });

    let (reload_err_tx, mut reload_err_rx) = tokio::sync::oneshot::channel::<String>();
    let hup_cancel = cancel.clone();
    let hup_daemon = Arc::clone(&daemon);
    let hup_task = tokio::spawn(async move {
        let mut reload_err_tx = Some(reload_err_tx);
        loop {
            tokio::select! {
                biased;
                _ = hup_cancel.cancelled() => return,
                res = sig_hup.recv() => {
                    if res.is_none() {
                        return;
                    }
                    match CatchUnwindFuture(AssertUnwindSafe(hup_daemon.reload())).await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            log_error!("reload failed", "error" => err);
                        }
                        Err((msg, stack)) => {
                            log_error!("reload panicked", "error" => &msg, "stack" => &stack);
                            if let Some(tx) = reload_err_tx.take() {
                                let _ = tx.send(format!("reload daemon: panic: {msg}"));
                            }
                            hup_cancel.cancel();
                            return;
                        }
                    }
                }
            }
        }
    });

    let run_res = match CatchUnwindFuture(AssertUnwindSafe(daemon.run(cancel.clone()))).await {
        Ok(res) => res,
        Err((msg, stack)) => {
            log_error!("daemon panicked", "error" => &msg, "stack" => &stack);
            Err(format!("panic: {msg}"))
        }
    };

    cancel.cancel();
    let _ = stop_task.await;
    let _ = hup_task.await;

    let panic_reload_res = match reload_err_rx.try_recv() {
        Ok(err) => Err(err),
        Err(_) => Ok(()),
    };

    join_results(run_res, panic_reload_res)
}

// ============================================================================
// Panic Isolation Future Wrapper
// ============================================================================

struct CatchUnwindFuture<F>(AssertUnwindSafe<F>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, (String, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is structurally pinned to `F`. On unwind we return
        // `Poll::Ready(Err(_))` immediately so `F` is never polled again.
        let inner = unsafe { self.map_unchecked_mut(|s| &mut s.0 .0) };
        match std::panic::catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
            Err(payload) => {
                let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                    (*s).to_string()
                } else if let Some(s) = payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unknown panic payload".to_string()
                };
                let stack = std::backtrace::Backtrace::force_capture().to_string();
                Poll::Ready(Err((msg, stack)))
            }
        }
    }
}

// ============================================================================
// Alert Park (alert_park.go)
// ============================================================================

struct AlertParkInner {
    by_run: HashMap<String, Vec<AlertUpdate>>,
    count: usize,
}

/// Keeps alert delivery observations of runs whose row is still waiting in the
/// deferred history writer (ADR-16) so they are written once the run row lands
/// instead of failing `alert_deliveries`' foreign key. Zero polling.
struct AlertPark {
    store: Arc<Store>,
    row_pending: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    mu: parking_lot::Mutex<AlertParkInner>,
}

impl AlertPark {
    fn new(
        store: Arc<Store>,
        row_pending: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    ) -> Self {
        Self {
            store,
            row_pending,
            mu: parking_lot::Mutex::new(AlertParkInner {
                by_run: HashMap::new(),
                count: 0,
            }),
        }
    }

    /// Writes updates whose run is already stored and parks the rest.
    fn record(&self, mut updates: Vec<AlertUpdate>) -> Result<(), String> {
        let now = Utc::now();
        for u in &mut updates {
            if u.at.is_none() {
                u.at = Some(now);
            }
        }
        let missing = self
            .store
            .record_alerts_for_stored_runs(&updates)
            .map_err(|e| e.to_string())?;
        self.park(missing);
        Ok(())
    }

    fn park(&self, missing: Vec<AlertUpdate>) {
        if missing.is_empty() {
            return;
        }
        let mut overflow = 0usize;
        let mut recheck: Vec<String> = Vec::new();
        {
            let mut inner = self.mu.lock();
            for u in missing {
                // Checked under `self.mu`: executor clears the pending flag before
                // its run-stored callback acquires `self.mu`, so a parked observation
                // is always flushed either by that callback or by `recheck` below.
                if !(self.row_pending)(&u.run_id) {
                    let entry = inner.by_run.entry(u.run_id.clone()).or_default();
                    if entry.is_empty() {
                        recheck.push(u.run_id.clone());
                    }
                    entry.push(u);
                    inner.count += 1;
                    continue;
                }
                if inner.count >= MAX_PARKED_ALERTS {
                    overflow += 1;
                    continue;
                }
                inner.by_run.entry(u.run_id.clone()).or_default().push(u);
                inner.count += 1;
            }
        }
        if overflow > 0 {
            log_warn!(
                "alert delivery observations discarded: too many runs awaiting deferred history",
                "count" => overflow,
                "limit" => MAX_PARKED_ALERTS
            );
        }
        let mut discarded = 0usize;
        for id in recheck {
            discarded += self.flush(&id);
        }
        if discarded > 0 {
            log_info!(
                "alert delivery observations not recorded: their run has no stored history",
                "count" => discarded
            );
        }
    }

    fn take_run(&self, run_id: &str) -> Vec<AlertUpdate> {
        let mut inner = self.mu.lock();
        if let Some(updates) = inner.by_run.remove(run_id) {
            inner.count = inner.count.saturating_sub(updates.len());
            updates
        } else {
            Vec::new()
        }
    }

    fn flush_updates(&self, run_id: &str, updates: Vec<AlertUpdate>) -> usize {
        if updates.is_empty() {
            return 0;
        }
        match self.store.record_alerts_for_stored_runs(&updates) {
            Ok(missing) => missing.len(),
            Err(err) => {
                log_warn!(
                    "recording parked alert delivery observations failed",
                    "run" => run_id,
                    "count" => updates.len(),
                    "error" => err
                );
                updates.len()
            }
        }
    }

    fn flush(&self, run_id: &str) -> usize {
        let updates = self.take_run(run_id);
        self.flush_updates(run_id, updates)
    }

    /// Synchronous flush helper (used in unit tests and non-Tokio contexts).
    #[cfg(test)]
    fn run_stored(&self, run_id: &str) {
        let n = self.flush(run_id);
        if n > 0 {
            log_info!(
                "alert delivery observations not recorded after their run was stored",
                "run" => run_id,
                "count" => n
            );
        }
    }

    /// History writer callback: takes parked updates synchronously under `self.mu`
    /// (preserving lock-ordering with `park()`), and only spawns blocking I/O
    /// when there are actually parked updates for `run_id`.
    fn run_stored_async(self: &Arc<Self>, run_id: String) {
        let updates = self.take_run(&run_id);
        if updates.is_empty() {
            return;
        }
        let park = Arc::clone(self);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let n = park.flush_updates(&run_id, updates);
                if n > 0 {
                    log_info!(
                        "alert delivery observations not recorded after their run was stored",
                        "run" => &run_id,
                        "count" => n
                    );
                }
            });
        } else {
            let n = park.flush_updates(&run_id, updates);
            if n > 0 {
                log_info!(
                    "alert delivery observations not recorded after their run was stored",
                    "run" => &run_id,
                    "count" => n
                );
            }
        }
    }
}

// ============================================================================
// Data Directory & Dual flock Locking
// ============================================================================

struct DaemonLock {
    file_lock: Option<File>,
    dir_lock: Option<File>,
}

impl DaemonLock {
    fn release(&mut self) -> Result<(), String> {
        let mut errs: Vec<String> = Vec::new();
        for slot in [&mut self.file_lock, &mut self.dir_lock] {
            if let Some(f) = slot.take() {
                if let Err(err) = flock_unlock(f.as_raw_fd()) {
                    errs.push(format!("unlock daemon data directory: {err}"));
                }
                drop(f);
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs.join("; "))
        }
    }
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

#[allow(dead_code)]
fn acquire_lock(data_dir: &Path) -> Result<DaemonLock, String> {
    acquire_lock_with_options(data_dir, false)
}

fn acquire_lock_with_options(data_dir: &Path, skip_pid_fsync: bool) -> Result<DaemonLock, String> {
    if let Ok(meta) = fs::symlink_metadata(data_dir) {
        if meta.file_type().is_symlink() {
            return Err("data directory must not be a symlink".to_string());
        }
    }
    create_dir_all_0700(data_dir).map_err(|e| e.to_string())?;
    ensure_private_data_dir(data_dir)?;

    // Lock the directory itself so a read-only daemon still excludes (and is
    // excluded by) a writable one.
    let dir_file = open_dir_readonly(data_dir).map_err(|e| e.to_string())?;
    if let Err(err) = flock_exclusive_nb(dir_file.as_raw_fd()) {
        return Err(format!("data directory is locked by another daemon: {err}"));
    }

    let lock_path = data_dir.join("minicrond.lock");
    let mut read_only = false;
    let file_res = open_lock_file_rw(&lock_path);
    let lock_file = match file_res {
        Ok(f) => f,
        Err(err) if is_readonly_or_perm(&err) => {
            // Read-only volume or directory (ADR-16): keep the directory lock
            // and lock an existing lock file read-only if one exists.
            read_only = true;
            match open_lock_file_ro(&lock_path) {
                Ok(f) => f,
                Err(ro_err) if ro_err.kind() == io::ErrorKind::NotFound => {
                    log_warn!(
                        "data directory is not writable; running without history writes",
                        "path" => data_dir.display()
                    );
                    return Ok(DaemonLock {
                        file_lock: None,
                        dir_lock: Some(dir_file),
                    });
                }
                Err(ro_err) => {
                    let _ = flock_unlock(dir_file.as_raw_fd());
                    return Err(ro_err.to_string());
                }
            }
        }
        Err(err) => {
            let _ = flock_unlock(dir_file.as_raw_fd());
            return Err(err.to_string());
        }
    };

    if let Err(err) = flock_exclusive_nb(lock_file.as_raw_fd()) {
        let _ = flock_unlock(dir_file.as_raw_fd());
        return Err(format!("data directory is locked by another daemon: {err}"));
    }

    if read_only {
        log_warn!(
            "data directory is not writable; running without history writes",
            "path" => data_dir.display()
        );
    } else if let Err(err) = write_lock_pid(&lock_file, skip_pid_fsync) {
        let _ = flock_unlock(lock_file.as_raw_fd());
        let _ = flock_unlock(dir_file.as_raw_fd());
        return Err(err);
    }

    Ok(DaemonLock {
        file_lock: Some(lock_file),
        dir_lock: Some(dir_file),
    })
}

fn create_dir_all_0700(dir: &Path) -> io::Result<()> {
    if dir.exists() {
        return Ok(());
    }
    DirBuilder::new().recursive(true).mode(0o700).create(dir)
}

/// Requires a directory without group/other access. An empty directory owned by
/// the daemon's effective user (ignoring `lost+found`) is tightened to `0700`;
/// a directory that already holds data is never modified.
fn ensure_private_data_dir(dir: &Path) -> Result<(), String> {
    let meta = fs::metadata(dir)
        .map_err(|_| "data directory must be a private directory".to_string())?;
    if !meta.is_dir() {
        return Err("data directory must be a private directory".to_string());
    }
    let perm = meta.permissions().mode() & 0o777;
    if perm & 0o077 == 0 {
        return Ok(());
    }
    let refuse = format!(
        "data directory {} must be a private directory (mode {:#o}; run chmod 700 on it, or point MINICROND_DATA at a subdirectory, which minicrond creates privately)",
        dir.display(),
        perm
    );
    // SAFETY: geteuid has no preconditions or side effects.
    let euid = unsafe { libc::geteuid() };
    if meta.uid() != euid {
        return Err(refuse);
    }
    let entries = fs::read_dir(dir).map_err(|_| refuse.clone())?;
    for entry in entries {
        let entry = entry.map_err(|_| refuse.clone())?;
        if entry.file_name() != "lost+found" {
            return Err(refuse);
        }
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("{refuse}: {e}"))?;
    log_warn!(
        "tightened an empty data directory to mode 0700",
        "path" => dir.display(),
        "previous_mode" => format!("{:#o}", perm)
    );
    Ok(())
}

fn open_dir_readonly(path: &Path) -> io::Result<File> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL byte"))?;
    // SAFETY: valid NUL-terminated path; returned fd is immediately owned.
    let fd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a newly opened valid descriptor owned by us.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    Ok(File::from(owned))
}

fn open_lock_file_rw(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

fn open_lock_file_ro(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

fn is_readonly_or_perm(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::PermissionDenied {
        return true;
    }
    matches!(
        err.raw_os_error(),
        Some(libc::EROFS) | Some(libc::EACCES) | Some(libc::EPERM)
    )
}

fn flock_exclusive_nb(fd: i32) -> io::Result<()> {
    loop {
        // SAFETY: valid open fd.
        let rc = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

fn flock_unlock(fd: i32) -> io::Result<()> {
    loop {
        // SAFETY: valid open fd.
        let rc = unsafe { libc::flock(fd, libc::LOCK_UN) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

fn write_lock_pid(mut f: &File, skip_fsync: bool) -> Result<(), String> {
    f.set_len(0)
        .map_err(|e| format!("truncate daemon lock: {e}"))?;
    f.seek(SeekFrom::Start(0))
        .map_err(|e| format!("seek daemon lock: {e}"))?;
    writeln!(f, "{}", std::process::id()).map_err(|e| format!("write daemon lock pid: {e}"))?;
    if !skip_fsync {
        f.sync_all()
            .map_err(|e| format!("sync daemon lock: {e}"))?;
    }
    Ok(())
}

fn write_private_file_0600(path: &Path, content: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    f.write_all(content)?;
    f.flush()?;
    Ok(())
}

// ============================================================================
// Daemon
// ============================================================================

struct DaemonState {
    cfg: Option<Config>,
    alert_channels: Vec<AlertChannel>,
    running: bool,
    stopping: bool,
    store: Option<Arc<Store>>,
    ldb: Option<Arc<LogDb>>,
    logs: Option<Arc<LogStore>>,
    exec: Option<Arc<executor::Service>>,
    sched: Option<Arc<Scheduler>>,
    superv: Option<Arc<Supervisor>>,
    api: Option<Arc<api::Server>>,
}

impl Default for DaemonState {
    fn default() -> Self {
        Self {
            cfg: None,
            alert_channels: Vec::new(),
            running: false,
            stopping: false,
            store: None,
            ldb: None,
            logs: None,
            exec: None,
            sched: None,
            superv: None,
            api: None,
        }
    }
}

#[cfg(test)]
type ExtraLoopFn =
    Arc<dyn Fn(CancellationToken) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Top-level `minicrond` daemon composition root.
pub struct Daemon {
    config_path: PathBuf,
    data_dir: PathBuf,
    version: String,
    profile: Profile,
    /// Serializes `reload`, `reconcile`, `save_alert_channel`, and
    /// `delete_alert_channel`. Shutdown waits for it only within a bounded budget.
    /// Never acquired by run-completion callbacks.
    reload_mu: AsyncMutex<()>,
    /// Short-held mutex guarding configuration and component handles.
    mu: parking_lot::Mutex<DaemonState>,
    /// Read lock-free/short-RwLock by run completion and worker exhaustion
    /// callbacks so reload waiting on a worker never deadlocks.
    alerts: parking_lot::RwLock<Option<Arc<alerts::Dispatcher>>>,
    /// Coalesced 1-permit wakeup for `disk_budget_loop`.
    disk_hint: Arc<Notify>,
    /// Wakes `worker_flush` and `log_prune` loops after reload.
    maint_wake: Arc<Notify>,
    executor_shutdown_budget: Duration,
    maintenance_join_budget: Duration,
    disk_check_cooldown: Duration,
    #[cfg(test)]
    extra_maintenance_loop: parking_lot::Mutex<Option<ExtraLoopFn>>,
    #[cfg(test)]
    disk_pass_hook: parking_lot::Mutex<Option<Arc<dyn Fn(CancellationToken) + Send + Sync>>>,
}

impl Daemon {
    /// Creates a new daemon configured for `config_path` and `data_dir` using
    /// [`Profile::Default`].
    pub fn new(config_path: PathBuf, data_dir: PathBuf) -> Arc<Self> {
        Self::with_version_and_profile(config_path, data_dir, crate::VERSION, Profile::Default)
    }

    /// Creates a new daemon configured for `config_path`, `data_dir`, and `profile`.
    pub fn new_with_profile(
        config_path: PathBuf,
        data_dir: PathBuf,
        profile: Profile,
    ) -> Arc<Self> {
        Self::with_version_and_profile(config_path, data_dir, crate::VERSION, profile)
    }

    /// Creates a new daemon with an explicit version string (useful for tests).
    pub fn with_version(
        config_path: PathBuf,
        data_dir: PathBuf,
        version: impl Into<String>,
    ) -> Arc<Self> {
        Self::with_version_and_profile(config_path, data_dir, version, Profile::Default)
    }

    /// Creates a new daemon with an explicit version string and runtime profile.
    pub fn with_version_and_profile(
        config_path: PathBuf,
        data_dir: PathBuf,
        version: impl Into<String>,
        profile: Profile,
    ) -> Arc<Self> {
        Arc::new(Self {
            config_path,
            data_dir,
            version: version.into(),
            profile,
            reload_mu: AsyncMutex::new(()),
            mu: parking_lot::Mutex::new(DaemonState::default()),
            alerts: parking_lot::RwLock::new(None),
            disk_hint: Arc::new(Notify::new()),
            maint_wake: Arc::new(Notify::new()),
            executor_shutdown_budget: profile.executor_shutdown_budget(),
            maintenance_join_budget: profile.maintenance_join_budget(),
            disk_check_cooldown: DEFAULT_DISK_CHECK_COOLDOWN,
            #[cfg(test)]
            extra_maintenance_loop: parking_lot::Mutex::new(None),
            #[cfg(test)]
            disk_pass_hook: parking_lot::Mutex::new(None),
        })
    }

    /// Returns the daemon's reported version string.
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns the active runtime profile.
    pub fn profile(&self) -> Profile {
        self.profile
    }

    /// Runs the full daemon lifecycle until `cancel` is triggered or a fatal
    /// HTTP listener error occurs, always executing staged shutdown before returning.
    pub async fn run(self: &Arc<Self>, cancel: CancellationToken) -> Result<(), String> {
        let mut lock = acquire_lock_with_options(&self.data_dir, self.profile.skip_lock_fsync())?;
        let run_res = self.run_with_lock(cancel).await;
        let release_res = lock.release();
        join_results(run_res, release_res)
    }

    async fn run_with_lock(self: &Arc<Self>, cancel: CancellationToken) -> Result<(), String> {
        let cfg = Config::load_with_profile(&self.config_path, self.profile)?;
        {
            let mut st = self.mu.lock();
            st.cfg = Some(cfg.clone());
            st.stopping = false;
            st.running = false;
        }

        let maintenance_stuck = Arc::new(AtomicBool::new(false));
        let db_opts = sqlite::Options::with_profile(cfg.storage.synchronous.clone(), self.profile);

        let data_dir = self.data_dir.clone();
        let db_opts_store = db_opts.clone();
        let st = tokio::task::spawn_blocking(move || Store::open(&data_dir, db_opts_store))
            .await
            .map_err(|e| format!("open metadata store task: {e}"))?
            .map_err(|e| e.to_string())?;
        self.mu.lock().store = Some(Arc::clone(&st));

        let inner_res = self
            .run_with_store(cancel, cfg, Arc::clone(&st), db_opts, Arc::clone(&maintenance_stuck))
            .await;

        let close_res = if maintenance_stuck.load(Ordering::Acquire) {
            log_error!("not closing the metadata database: a maintenance or shutdown step is still running; SQLite recovers at the next start");
            Ok(())
        } else {
            let st_close = Arc::clone(&st);
            teardown_step(
                "close metadata store",
                self.profile.store_close_budget(),
                &maintenance_stuck,
                move || st_close.close().map_err(|err| err.to_string()),
            )
            .await
        };

        join_results(inner_res, close_res)
    }

    async fn run_with_store(
        self: &Arc<Self>,
        cancel: CancellationToken,
        cfg: Config,
        st: Arc<Store>,
        db_opts: sqlite::Options,
        maintenance_stuck: Arc<AtomicBool>,
    ) -> Result<(), String> {
        if !self.profile.defer_startup_sweeps() {
            // ADR-16: startup writes that only maintain history must not keep
            // jobs and workers from running.
            let st_c = Arc::clone(&st);
            match tokio::task::spawn_blocking(move || st_c.interrupt_alerts()).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if cancel.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "marking interrupted alerts failed; continuing startup",
                        "error" => err
                    );
                }
                Err(err) => {
                    log_error!(
                        "marking interrupted alerts panicked; continuing startup",
                        "error" => err
                    );
                }
            }
        }

        let logs_dir = self.data_dir.join("logs");
        let profile = self.profile;
        let logs = tokio::task::spawn_blocking(move || LogStore::new_with_profile(logs_dir, profile))
            .await
            .map_err(|e| format!("open logstore task: {e}"))?
            .map_err(|e| e.to_string())?;

        // ADR-16: opening/migrating the log archive DB is history; on failure
        // run with file log buffers alone until the next start. Under
        // `Profile::Minimal`, defer opening until the first archive/read/prune.
        let ldb = if self.profile.lazy_logdb() {
            logs.set_lazy_db(self.data_dir.clone(), db_opts);
            None
        } else {
            let data_dir_ldb = self.data_dir.clone();
            match tokio::task::spawn_blocking(move || LogDb::open(&data_dir_ldb, db_opts)).await {
                Ok(Ok(db)) => Some(db),
                Ok(Err(err)) => {
                    if cancel.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "opening the log archive database failed; running with file log buffers only until the next start",
                        "error" => err
                    );
                    None
                }
                Err(err) => {
                    log_error!(
                        "opening the log archive database panicked; running with file log buffers only until the next start",
                        "error" => err
                    );
                    None
                }
            }
        };

        {
            let mut guard = self.mu.lock();
            guard.ldb = ldb.clone();
            guard.logs = Some(Arc::clone(&logs));
        }

        if let Some(ref db) = ldb {
            logs.attach_db(Some(Arc::clone(db)));
        }
        logs.set_frame_sync(cfg.logs.durability == "frame");
        logs.set_group_sync(
            Duration::from_millis(cfg.logs.sync_interval.max(0) as u64),
            cfg.logs.sync_max_dirty << 10,
        );
        self.apply_disk_policy(&logs, &cfg.logs);
        {
            let hint = Arc::clone(&self.disk_hint);
            logs.set_pressure_hook(Some(Arc::new(move || {
                hint.notify_one();
            })));
        }
        logs.start_archiver();

        let shutdown_by: Arc<parking_lot::Mutex<Option<Instant>>> =
            Arc::new(parking_lot::Mutex::new(None));

        let inner_res = self
            .run_with_logs(
                cancel,
                cfg,
                st,
                Arc::clone(&logs),
                ldb.clone(),
                Arc::clone(&maintenance_stuck),
                Arc::clone(&shutdown_by),
            )
            .await;

        // Step 10: stop archiver with profile-bounded deadline.
        {
            let now = Instant::now();
            let (arch_floor, arch_ceil) = self.profile.archiver_stop_bounds();
            let default_by = now + arch_ceil;
            let archive_by = match *shutdown_by.lock() {
                Some(sb) => default_by.min(sb.max(now + arch_floor)),
                None => default_by,
            };
            let archive_dur = archive_by.saturating_duration_since(now);
            let archive_cancel = CancellationToken::new();
            let timer_cancel = archive_cancel.clone();
            let timer_done = CancellationToken::new();
            let timer_done_c = timer_done.clone();
            let timer_handle = tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = timer_done_c.cancelled() => {}
                    _ = tokio::time::sleep(archive_dur) => {
                        timer_cancel.cancel();
                    }
                }
            });
            let logs_stop = Arc::clone(&logs);
            let stop_res = teardown_step(
                "stop log archiver",
                archive_dur + self.profile.archiver_stop_slack(),
                &maintenance_stuck,
                move || {
                    logs_stop
                        .stop_archiver(Some(&archive_cancel))
                        .map_err(|err| err.to_string())
                },
            )
            .await;
            timer_done.cancel();
            let _ = timer_handle.await;
            if let Err(err) = stop_res {
                log_warn!(
                    "log archival interrupted at shutdown; the next start will finish it",
                    "error" => err
                );
            }
        }

        // Step 11a: close logdb (including lazily opened one) if maintenance did not stick.
        let taken_ldb = logs.take_db();
        if let Some(db) = ldb.or(taken_ldb) {
            if maintenance_stuck.load(Ordering::Acquire) {
                log_error!("not closing the log database: a maintenance or shutdown step is still running; SQLite recovers at the next start");
            } else {
                let _ = teardown_step(
                    "close log database",
                    self.profile.store_close_budget(),
                    &maintenance_stuck,
                    move || {
                        db.close();
                        Ok(())
                    },
                )
                .await;
            }
        }

        inner_res
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_with_logs(
        self: &Arc<Self>,
        cancel: CancellationToken,
        cfg: Config,
        st: Arc<Store>,
        logs: Arc<LogStore>,
        _ldb: Option<Arc<LogDb>>,
        maintenance_stuck: Arc<AtomicBool>,
        shutdown_by: Arc<parking_lot::Mutex<Option<Instant>>>,
    ) -> Result<(), String> {
        let max_line = (cfg.logs.max_line.max(0) as usize) << 10;
        let exec = executor::Service::new_with_profile(
            Arc::clone(&st),
            Arc::clone(&logs),
            cfg.scheduler.max_concurrent_runs.max(0) as usize,
            max_line,
            cfg.scheduler.trusted_path.clone(),
            queue_options(&cfg.queue),
            self.profile,
        );
        exec.set_shutdown_grace(Duration::from_secs(
            cfg.scheduler.shutdown_grace.max(0) as u64,
        ));

        let exec_for_park = Arc::clone(&exec);
        let parked = Arc::new(AlertPark::new(
            Arc::clone(&st),
            Arc::new(move |run_id: &str| exec_for_park.run_history_pending(run_id)),
        ));

        {
            let weak = Arc::downgrade(self);
            exec.set_on_finished(Arc::new(move |run, def| {
                if let Some(d) = weak.upgrade() {
                    let disp = d.alerts.read().clone();
                    if let Some(dispatcher) = disp {
                        dispatcher.notify(run, def);
                    }
                }
            }));
        }
        {
            let parked_cb = Arc::clone(&parked);
            exec.set_on_run_stored(Arc::new(move |run_id| {
                parked_cb.run_stored_async(run_id);
            }));
        }

        self.mu.lock().exec = Some(Arc::clone(&exec));

        let (channels, defs) = if self.profile.defer_startup_sweeps() {
            // Coalesce startup SQLite bootstrap onto one blocking call to avoid
            // spawning multiple blocking threads during container boot while
            // preserving exact ADR-16 per-step non-fatal semantics.
            let st_c = Arc::clone(&st);
            let exec_c = Arc::clone(&exec);
            let cfg_defs = cfg.definitions();
            let cancel_c = cancel.clone();
            tokio::task::spawn_blocking(move || -> Result<(Vec<AlertChannel>, Vec<Definition>), String> {
                if let Err(err) = st_c.interrupt_alerts() {
                    if cancel_c.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "marking interrupted alerts failed; continuing startup",
                        "error" => err
                    );
                }
                let recoverable = match st_c.recoverable() {
                    Ok(runs) => runs,
                    Err(err) => {
                        if cancel_c.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading runs to recover failed; continuing startup",
                            "error" => err
                        );
                        Vec::new()
                    }
                };
                if !recoverable.is_empty() {
                    exec_c.cleanup_recovered(&recoverable);
                }
                if let Err(err) = st_c.recover() {
                    if cancel_c.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "marking interrupted runs failed; they stay nonterminal until a later start recovers them",
                        "error" => err
                    );
                }
                let channels = match st_c.alert_channels() {
                    Ok(ch) => ch,
                    Err(err) => {
                        if cancel_c.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading alert channels failed; starting without alert channels",
                            "error" => err
                        );
                        Vec::new()
                    }
                };
                validate_alert_references(&cfg_defs, &channels)?;
                if let Err(err) = st_c.sync_config_definitions(&cfg_defs) {
                    if cancel_c.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "syncing config definitions failed; running the stored definitions",
                        "error" => format!("sync config definitions: {err}")
                    );
                }
                let defs = match st_c.definitions() {
                    Ok(d) => d,
                    Err(err) => {
                        if cancel_c.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading definitions failed; running config definitions only",
                            "error" => err
                        );
                        cfg_defs
                    }
                };
                validate_alert_references(&defs, &channels)?;
                Ok((channels, defs))
            })
            .await
            .map_err(|e| format!("startup bootstrap task: {e}"))??
        } else {
            // Crash recovery (non-fatal on DB error per ADR-16).
            let recoverable = {
                let st_c = Arc::clone(&st);
                match tokio::task::spawn_blocking(move || st_c.recoverable()).await {
                    Ok(Ok(runs)) => runs,
                    Ok(Err(err)) => {
                        if cancel.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading runs to recover failed; continuing startup",
                            "error" => err
                        );
                        Vec::new()
                    }
                    Err(err) => {
                        log_error!(
                            "reading runs to recover panicked; continuing startup",
                            "error" => err
                        );
                        Vec::new()
                    }
                }
            };
            if !recoverable.is_empty() {
                let exec_c = Arc::clone(&exec);
                let _ = tokio::task::spawn_blocking(move || exec_c.cleanup_recovered(&recoverable)).await;
            }
            {
                let st_c = Arc::clone(&st);
                match tokio::task::spawn_blocking(move || st_c.recover()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        if cancel.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "marking interrupted runs failed; they stay nonterminal until a later start recovers them",
                            "error" => err
                        );
                    }
                    Err(err) => {
                        log_error!("marking interrupted runs panicked", "error" => err);
                    }
                }
            }

            // Load & validate alert channels.
            let channels = {
                let st_c = Arc::clone(&st);
                match tokio::task::spawn_blocking(move || st_c.alert_channels()).await {
                    Ok(Ok(ch)) => ch,
                    Ok(Err(err)) => {
                        if cancel.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading alert channels failed; starting without alert channels",
                            "error" => err
                        );
                        Vec::new()
                    }
                    Err(err) => {
                        log_error!(
                            "reading alert channels panicked; starting without alert channels",
                            "error" => err
                        );
                        Vec::new()
                    }
                }
            };
            validate_alert_references(&cfg.definitions(), &channels)?;

            // Sync config-owned definitions (non-fatal on DB error per ADR-16).
            {
                let st_c = Arc::clone(&st);
                let cfg_defs = cfg.definitions();
                match tokio::task::spawn_blocking(move || st_c.sync_config_definitions(&cfg_defs))
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        if cancel.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "syncing config definitions failed; running the stored definitions",
                            "error" => format!("sync config definitions: {err}")
                        );
                    }
                    Err(err) => {
                        log_error!("syncing config definitions panicked", "error" => err);
                    }
                }
            }

            // Startup log sweeps via spawn_blocking.
            {
                let logs_c = Arc::clone(&logs);
                let c1 = cancel.clone();
                match tokio::task::spawn_blocking(move || logs_c.archive_orphans(Some(&c1))).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        log_error!("orphaned log sweep failed", "error" => err);
                    }
                    Err(err) => {
                        log_error!("orphaned log sweep panicked", "error" => err);
                    }
                }
            }
            {
                let logs_c = Arc::clone(&logs);
                let c2 = cancel.clone();
                match tokio::task::spawn_blocking(move || logs_c.sweep_archive_files(Some(&c2)))
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        log_error!("archived log file sweep failed", "error" => err);
                    }
                    Err(err) => {
                        log_error!("archived log file sweep panicked", "error" => err);
                    }
                }
            }

            let defs = {
                let st_c = Arc::clone(&st);
                match tokio::task::spawn_blocking(move || st_c.definitions()).await {
                    Ok(Ok(d)) => d,
                    Ok(Err(err)) => {
                        if cancel.is_cancelled() {
                            return Err("context canceled".to_string());
                        }
                        log_error!(
                            "reading definitions failed; running config definitions only",
                            "error" => err
                        );
                        cfg.definitions()
                    }
                    Err(err) => {
                        log_error!(
                            "reading definitions panicked; running config definitions only",
                            "error" => err
                        );
                        cfg.definitions()
                    }
                }
            };
            validate_alert_references(&defs, &channels)?;
            (channels, defs)
        };

        // Create Scheduler, Supervisor, and API Server.
        let sched = Scheduler::new_with_profile(Arc::clone(&st), Arc::clone(&exec), self.profile);
        let superv = {
            let weak = Arc::downgrade(self);
            Supervisor::new(
                Arc::clone(&st),
                Arc::clone(&exec),
                Some(Arc::new(move |def, outcome| {
                    if let Some(d) = weak.upgrade() {
                        let disp = d.alerts.read().clone();
                        if let Some(dispatcher) = disp {
                            dispatcher.notify_exhausted(&def, &outcome);
                        }
                    }
                })),
            )
        };

        let hooks = self.build_server_hooks();
        let api_server = api::Server::new(
            self.version.clone(),
            Arc::clone(&st),
            Arc::clone(&logs),
            Arc::clone(&exec),
            Arc::clone(&sched),
            Arc::clone(&superv),
            hooks,
        );
        let base_path = std::env::var("MINICROND_BASE_PATH").unwrap_or_default();
        api_server.set_base_path(&base_path)?;
        api_server.set_tcp_enabled(cfg.server.tcp_on());
        api_server.set_read_limits(
            cfg.reads.slots.max(0) as usize,
            cfg.reads.budget_bytes(),
            Duration::from_secs(cfg.reads.work_timeout.max(0) as u64),
        );
        api_server.set_job_defaults(cfg.effective_job_defaults());
        api_server.set_timezone(cfg.scheduler.timezone.clone());

        {
            let mut guard = self.mu.lock();
            guard.sched = Some(Arc::clone(&sched));
            guard.superv = Some(Arc::clone(&superv));
            guard.api = Some(Arc::clone(&api_server));
        }

        // Initialize bearer token only when TCP is enabled (when TCP is
        // disabled `initialize_token` is a no-op, so skip spawning a blocking
        // task on Unix-socket-only sidecars).
        if cfg.server.tcp_on() {
            let api_c = Arc::clone(&api_server);
            let token = match tokio::task::spawn_blocking(move || api_c.initialize_token()).await {
                Ok(Ok(tok)) => tok,
                Ok(Err(err)) => {
                    if cancel.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    log_error!(
                        "initializing the API token failed; TCP API requests are refused until a token exists (the Unix socket still works)",
                        "error" => err
                    );
                    String::new()
                }
                Err(err) => {
                    log_error!("initializing the API token panicked", "error" => err);
                    String::new()
                }
            };
            if !token.is_empty() {
                let path = self.data_dir.join("initial-token");
                let mut data = token.into_bytes();
                data.push(b'\n');
                if let Err(err) = write_private_file_0600(&path, &data) {
                    log_error!(
                        "writing the initial token file failed; rotate the token with the local CLI",
                        "path" => path.display(),
                        "error" => err
                    );
                } else {
                    log_warn!(
                        "initial bearer token written to restricted one-time file",
                        "path" => path.display()
                    );
                }
            }
        }

        let parked_for_disp = Arc::clone(&parked);
        let record_cb: alerts::RecordFunc = Arc::new(move |records: Vec<AlertRecord>| {
            let updates: Vec<AlertUpdate> = records
                .into_iter()
                .map(|r| AlertUpdate {
                    run_id: r.run_id,
                    channel: r.channel,
                    status: r.status,
                    attempts: r.attempts.clamp(0, i32::MAX as i64) as i32,
                    last_error: r.reason,
                    at: None,
                })
                .collect();
            parked_for_disp.record(updates)
        });
        let dispatcher = alerts::Dispatcher::new(&channels, Some(record_cb))?;
        *self.alerts.write() = Some(Arc::clone(&dispatcher));
        self.mu.lock().alert_channels = channels;

        let maint_cancel = cancel.child_token();
        let mut maint_handles: Vec<JoinHandle<()>> = Vec::new();

        // From here on, staged shutdown ALWAYS runs even if [[init]], reload,
        // or api.start fails.
        let active_res = self
            .run_active(
                &cancel,
                &maint_cancel,
                &mut maint_handles,
                &cfg,
                &st,
                &logs,
                &exec,
                &sched,
                &superv,
                &api_server,
                defs,
            )
            .await;

        let overall_deadline = Instant::now() + self.profile.shutdown_budget();
        *shutdown_by.lock() = Some(overall_deadline);

        let shutdown_res = self
            .run_shutdown(
                overall_deadline,
                maint_cancel,
                maint_handles,
                maintenance_stuck,
                api_server,
                sched,
                superv,
                exec,
                dispatcher,
            )
            .await;

        join_results(active_res, shutdown_res)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_active(
        self: &Arc<Self>,
        cancel: &CancellationToken,
        maint_cancel: &CancellationToken,
        maint_handles: &mut Vec<JoinHandle<()>>,
        cfg: &Config,
        st: &Arc<Store>,
        logs: &Arc<LogStore>,
        exec: &Arc<executor::Service>,
        sched: &Arc<Scheduler>,
        superv: &Arc<Supervisor>,
        api_server: &Arc<api::Server>,
        defs: Vec<Definition>,
    ) -> Result<(), String> {
        // Sequential [[init]] tasks.
        for init in &cfg.init {
            if !init.is_enabled() {
                continue;
            }
            if cancel.is_cancelled() {
                return Err("context canceled".to_string());
            }
            let st_c = Arc::clone(st);
            let init_name = init.name.clone();
            let def_lookup =
                tokio::task::spawn_blocking(move || st_c.definition(&init_name)).await;
            let (def, hash) = match def_lookup {
                Ok(Ok(pair)) => pair,
                Ok(Err(err)) => {
                    if cancel.is_cancelled() {
                        return Err("context canceled".to_string());
                    }
                    let (_, hash) = model::canonical_definition(init)
                        .map_err(|e| format!("init {}: canonicalize: {e}", init.name))?;
                    log_warn!(
                        "init definition lookup failed; using config definition",
                        "init" => &init.name,
                        "error" => err
                    );
                    (init.clone(), hash)
                }
                Err(err) => {
                    return Err(format!("init {}: definition lookup task: {err}", init.name));
                }
            };

            let run = exec
                .trigger(def, hash, "startup", None)
                .await
                .map_err(|e| format!("init {}: {e}", init.name))?;

            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("context canceled".to_string()),
                _ = exec.wait_run(&run.id) => {}
            }

            // The in-memory outcome decides; the stored row may still be
            // waiting for a failing database (ADR-16).
            let finished = match exec.take_outcome(&run.id) {
                Some(r) => r,
                None => {
                    let st_c = Arc::clone(st);
                    let rid = run.id.clone();
                    tokio::task::spawn_blocking(move || st_c.run(&rid))
                        .await
                        .map_err(|e| format!("init {}: read run task: {e}", init.name))?
                        .map_err(|e| format!("init {}: {e}", init.name))?
                }
            };
            if finished.status != "succeeded" {
                return Err(format!(
                    "init {}: run {} ended {}",
                    init.name, run.id, finished.status
                ));
            }
        }

        // Resume durable execution queue AFTER [[init]] tasks complete.
        if let Err(err) = exec.resume_queue().await {
            if cancel.is_cancelled() {
                return Err("context canceled".to_string());
            }
            log_error!(
                "resuming the execution queue failed; queued runs wait until the next start",
                "error" => err
            );
        }

        // Start Scheduler & Supervisor.
        sched
            .reload(defs.clone())
            .await
            .map_err(|e| e.to_string())?;
        superv.reload(defs).await.map_err(|e| e.to_string())?;

        // Start HTTP listeners.
        let socket_path = if cfg.server.unix_on() {
            Some(self.data_dir.join("minicrond.sock"))
        } else {
            None
        };
        api_server.start(&cfg.server.bind, socket_path.as_deref())?;

        // Mark ready.
        self.mu.lock().running = true;
        api_server.set_ready(true);

        // Under `Profile::Minimal`, run startup orphan/archive sweeps only
        // after ready and only when files actually exist on disk.
        if self.profile.defer_startup_sweeps() {
            let d = Arc::clone(self);
            let logs_c = Arc::clone(logs);
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = c.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
                let data_dir = d.data_dir.clone();
                let logs_peek = Arc::clone(&logs_c);
                let (has_bufs, has_files) = match tokio::task::spawn_blocking(move || {
                    (
                        logs_peek.has_buffer_files(),
                        has_any_log_archive_files(&data_dir),
                    )
                })
                .await
                {
                    Ok(pair) => pair,
                    Err(_) => return,
                };
                if c.is_cancelled() {
                    return;
                }
                if has_bufs {
                    let logs_op = Arc::clone(&logs_c);
                    let c1 = c.clone();
                    match logs_c
                        .io()
                        .spawn_blocking(move || logs_op.archive_orphans(Some(&c1)))
                        .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if !c.is_cancelled() {
                                log_error!("orphaned log sweep failed", "error" => err);
                            }
                        }
                        Err(err) => {
                            log_error!("orphaned log sweep panicked", "error" => err);
                        }
                    }
                }
                if has_files && !c.is_cancelled() {
                    let logs_op = Arc::clone(&logs_c);
                    let c2 = c.clone();
                    match logs_c
                        .io()
                        .spawn_blocking(move || logs_op.sweep_archive_files(Some(&c2)))
                        .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            if !c.is_cancelled() {
                                log_error!("archived log file sweep failed", "error" => err);
                            }
                        }
                        Err(err) => {
                            log_error!("archived log file sweep panicked", "error" => err);
                        }
                    }
                }
                if (has_bufs || has_files) && !c.is_cancelled() {
                    d.request_disk_check();
                }
            }));
        }

        // Start 4 supervised maintenance loops (+ optional test loop).
        {
            let d = Arc::clone(self);
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                supervise_maintenance(c, "retention", move |ctx| {
                    let d = Arc::clone(&d);
                    Box::pin(async move { d.retention_loop(ctx).await })
                })
                .await;
            }));
        }
        {
            let d = Arc::clone(self);
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                supervise_maintenance(c, "worker log flush", move |ctx| {
                    let d = Arc::clone(&d);
                    Box::pin(async move { d.worker_flush_loop(ctx).await })
                })
                .await;
            }));
        }
        {
            let d = Arc::clone(self);
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                supervise_maintenance(c, "log prune", move |ctx| {
                    let d = Arc::clone(&d);
                    Box::pin(async move { d.log_prune_loop(ctx).await })
                })
                .await;
            }));
        }
        {
            let d = Arc::clone(self);
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                supervise_maintenance(c, "log disk budget", move |ctx| {
                    let d = Arc::clone(&d);
                    Box::pin(async move { d.disk_budget_loop(ctx).await })
                })
                .await;
            }));
        }
        #[cfg(test)]
        if let Some(extra) = self.extra_maintenance_loop.lock().clone() {
            let c = maint_cancel.clone();
            maint_handles.push(tokio::spawn(async move {
                supervise_maintenance(c, "test", move |ctx| extra(ctx)).await;
            }));
        }

        let socket_display = socket_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        log_info!(
            "minicrond ready",
            "profile" => self.profile.as_str(),
            "tcp_enabled" => cfg.server.tcp_on(),
            "bind" => &cfg.server.bind,
            "socket" => socket_display
        );

        let mut err_rx = api_server.take_error_rx();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Ok(()),
            maybe_err = async {
                match err_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match maybe_err {
                    Some(err) => Err(format!("HTTP service failed: {err}")),
                    None => Ok(()),
                }
            }
        }
    }

    // ========================================================================
    // Staged Shutdown (45s overall budget)
    // ========================================================================

    #[allow(clippy::too_many_arguments)]
    async fn run_shutdown(
        &self,
        overall_deadline: Instant,
        maint_cancel: CancellationToken,
        maint_handles: Vec<JoinHandle<()>>,
        maintenance_stuck: Arc<AtomicBool>,
        api_server: Arc<api::Server>,
        sched: Arc<Scheduler>,
        superv: Arc<Supervisor>,
        exec: Arc<executor::Service>,
        dispatcher: Arc<alerts::Dispatcher>,
    ) -> Result<(), String> {
        let mut errs: Vec<String> = Vec::new();

        // 1. Signal everything that can run long.
        maint_cancel.cancel();
        api_server.begin_shutdown();
        {
            let mut st = self.mu.lock();
            st.stopping = true;
            st.running = false;
        }
        superv.begin_shutdown();

        let stage_cap = self.profile.stage_shutdown_cap();

        // 2. Wait up to stage_cap for an in-flight reload.
        let reload_budget = remaining_capped(overall_deadline, stage_cap);
        let reload_guard = tokio::time::timeout(reload_budget, self.reload_mu.lock())
            .await
            .ok();
        if reload_guard.is_none() {
            log_warn!("reload still in progress at shutdown; stopping without waiting for it");
        }

        // 3. Refuse new executor work before stopping scheduler so any blocked
        //    scheduler Trigger unblocks with ExecutorError::Shutdown.
        exec.begin_shutdown();

        // 4. Stop scheduler up to stage_cap, then release reload_mu if held.
        let sched_budget = remaining_capped(overall_deadline, stage_cap);
        let sched_c = Arc::clone(&sched);
        let sched_task = tokio::spawn(async move {
            sched_c.stop().await;
        });
        let (sched_tx, sched_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = sched_task.await;
            let _ = sched_tx.send(());
        });
        if tokio::time::timeout(sched_budget, sched_rx).await.is_err() {
            log_warn!("scheduler loops did not stop within the shutdown budget");
            errs.push("scheduler shutdown: timed out".to_string());
        }
        drop(reload_guard);

        // 5. Executor shutdown (15s default, 5s minimal).
        let exec_budget = remaining_capped(overall_deadline, self.executor_shutdown_budget);
        if let Err(err) = exec.shutdown(exec_budget).await {
            errs.push(err.to_string());
        }

        // 6. Supervisor shutdown (5s default, 1s minimal).
        let super_budget = remaining_capped(overall_deadline, stage_cap);
        if let Err(err) = superv.shutdown(super_budget).await {
            errs.push(format!("worker supervision shutdown: {err}"));
        }

        // 7. Join maintenance tasks up to budget; if stuck, skip closing DBs.
        if !maint_handles.is_empty() {
            let (joined_tx, joined_rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                for h in maint_handles {
                    let _ = h.await;
                }
                let _ = joined_tx.send(());
            });
            let maint_budget = remaining_capped(overall_deadline, self.maintenance_join_budget);
            if tokio::time::timeout(maint_budget, joined_rx)
                .await
                .is_err()
            {
                maintenance_stuck.store(true, Ordering::Release);
                log_error!("maintenance loops did not stop within the shutdown budget; databases will be left open");
                errs.push("maintenance shutdown: timed out".to_string());
            }
        }

        // 8. Drain alerts within profile bounds on spawn_blocking.
        let remaining = overall_deadline.saturating_duration_since(Instant::now());
        let (alert_floor, alert_ceil) = self.profile.alert_drain_bounds();
        let alert_budget = remaining.clamp(alert_floor, alert_ceil);
        match tokio::task::spawn_blocking(move || dispatcher.close(alert_budget)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => errs.push(err),
            Err(err) => errs.push(format!("alert dispatcher close task: {err}")),
        }

        // 9. HTTP API shutdown (5s default, 1s minimal).
        if let Err(err) = api_server.shutdown(stage_cap).await {
            errs.push(err);
        }

        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs.join("; "))
        }
    }

    // ========================================================================
    // ServerHooks Wiring
    // ========================================================================

    fn build_server_hooks(self: &Arc<Self>) -> ServerHooks {
        let weak_reload = Arc::downgrade(self);
        let weak_reconcile = Arc::downgrade(self);
        let weak_list = Arc::downgrade(self);
        let weak_save = Arc::downgrade(self);
        let weak_delete = Arc::downgrade(self);
        let weak_test = Arc::downgrade(self);
        let weak_depth = Arc::downgrade(self);

        ServerHooks {
            reload: Some(Arc::new(move || {
                let weak = weak_reload.clone();
                Box::pin(async move {
                    let Some(d) = weak.upgrade() else {
                        return Err("daemon is not ready".to_string());
                    };
                    d.reload().await
                })
            })),
            reconcile: Some(Arc::new(move || {
                let weak = weak_reconcile.clone();
                Box::pin(async move {
                    let Some(d) = weak.upgrade() else {
                        return Err("daemon is not ready".to_string());
                    };
                    d.reconcile().await
                })
            })),
            alert_channels: Some(Arc::new(move || {
                weak_list
                    .upgrade()
                    .map(|d| d.current_alert_channels())
                    .unwrap_or_default()
            })),
            save_alert_channel: Some(Arc::new(move |ch| {
                let weak = weak_save.clone();
                Box::pin(async move {
                    let Some(d) = weak.upgrade() else {
                        return Err(AlertMutationError::Internal(
                            "daemon is not ready".to_string(),
                        ));
                    };
                    d.save_alert_channel(ch).await
                })
            })),
            delete_alert_channel: Some(Arc::new(move |name, remove_refs| {
                let weak = weak_delete.clone();
                Box::pin(async move {
                    let Some(d) = weak.upgrade() else {
                        return Err(AlertMutationError::Internal(
                            "daemon is not ready".to_string(),
                        ));
                    };
                    d.delete_alert_channel(&name, remove_refs).await
                })
            })),
            test_alert_channel: Some(Arc::new(move |name| {
                let weak = weak_test.clone();
                Box::pin(async move {
                    let Some(d) = weak.upgrade() else {
                        return Err(AlertTestError::DeliveryFailed(
                            "alert dispatcher is not ready".to_string(),
                        ));
                    };
                    let disp = d.alerts.read().clone();
                    let Some(dispatcher) = disp else {
                        return Err(AlertTestError::DeliveryFailed(
                            "alert dispatcher is not ready".to_string(),
                        ));
                    };
                    match tokio::task::spawn_blocking(move || dispatcher.test_channel(&name)).await
                    {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(msg)) if msg.starts_with("unknown alert channel") => {
                            Err(AlertTestError::NotFound(msg))
                        }
                        Ok(Err(msg)) => Err(AlertTestError::DeliveryFailed(msg)),
                        Err(err) => Err(AlertTestError::DeliveryFailed(err.to_string())),
                    }
                })
            })),
            alert_queue_depth: Some(Arc::new(move || {
                weak_depth
                    .upgrade()
                    .and_then(|d| d.alerts.read().clone())
                    .map(|disp| disp.queue_depth())
                    .unwrap_or(0)
            })),
        }
    }

    // ========================================================================
    // Hot Reload, Quiet Reconcile, and Alert Channel Mutations
    // ========================================================================

    /// Reloads configuration from disk, rejects restart-required changes,
    /// syncs config-owned definitions, applies live settings, and resets
    /// workers via `Supervisor::reload`.
    pub async fn reload(&self) -> Result<(), String> {
        let _guard = self.reload_mu.lock().await;
        let current = self.ready_config()?;
        let cfg = Config::load_with_profile(&self.config_path, self.profile)?;
        if let Some(diff) = current.restart_required_diff(&cfg) {
            return Err(diff);
        }

        let (st, logs, exec, api_server) = {
            let guard = self.mu.lock();
            (
                guard
                    .store
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
                guard
                    .logs
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
                guard
                    .exec
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
                guard
                    .api
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
            )
        };

        let defs = {
            let st_c = Arc::clone(&st);
            tokio::task::spawn_blocking(move || st_c.definitions())
                .await
                .map_err(|e| format!("read definitions task: {e}"))?
                .map_err(|e| e.to_string())?
        };
        let mut active = cfg.definitions();
        for def in defs {
            if def.source != "config" {
                active.push(def);
            }
        }
        validate_alert_references(&active, &self.current_alert_channels())?;

        {
            let st_c = Arc::clone(&st);
            let cfg_defs = cfg.definitions();
            tokio::task::spawn_blocking(move || st_c.sync_config_definitions(&cfg_defs))
                .await
                .map_err(|e| format!("sync config definitions task: {e}"))?
                .map_err(|e| format!("sync config definitions: {e}"))?;
        }

        self.mu.lock().cfg = Some(cfg.clone());
        exec.set_shutdown_grace(Duration::from_secs(
            cfg.scheduler.shutdown_grace.max(0) as u64,
        ));
        let frame_sync = cfg.logs.durability == "frame";
        let prev_frame_sync = logs.is_frame_sync();
        logs.set_frame_sync(frame_sync);
        if frame_sync != prev_frame_sync {
            if let Some((current, desired)) = logs.io_thread_mismatch(frame_sync) {
                log_warn!(
                    "logs.durability changed on reload; log I/O threads keep their startup count until restart",
                    "durability" => &cfg.logs.durability,
                    "current_threads" => current,
                    "restart_threads" => desired,
                );
            }
        }
        logs.set_group_sync(
            Duration::from_millis(cfg.logs.sync_interval.max(0) as u64),
            cfg.logs.sync_max_dirty << 10,
        );
        self.apply_disk_policy(&logs, &cfg.logs);
        api_server.set_job_defaults(cfg.effective_job_defaults());
        api_server.set_timezone(cfg.scheduler.timezone.clone());
        self.maint_wake.notify_waiters();
        self.request_disk_check();

        self.reconcile_locked(true).await
    }

    /// Refreshes scheduler and worker supervisor from the authoritative
    /// registry without resetting unchanged workers (ADR-25).
    ///
    /// Only the preparation is bounded. Applying the definitions must not be
    /// abandoned: it stops changed workers before it starts their replacements.
    pub async fn reconcile(&self) -> Result<(), String> {
        let prepare = async {
            let guard = self.reload_mu.lock().await;
            let _ = self.ready_config()?;
            let defs = self.stored_definitions().await?;
            Ok::<_, String>((guard, defs))
        };
        let (_guard, defs) = tokio::time::timeout(RECONCILE_PREPARE_TIMEOUT, prepare)
            .await
            .map_err(|_| "reconcile timed out".to_string())??;
        self.apply_definitions(defs, false).await
    }

    /// Persists an alert channel and atomically reloads the live alert registry.
    pub async fn save_alert_channel(
        &self,
        channel: AlertChannel,
    ) -> Result<AlertChannel, AlertMutationError> {
        let _guard = self.reload_mu.lock().await;
        let _ = self.ready_config().map_err(AlertMutationError::Internal)?;
        let st = self
            .mu
            .lock()
            .store
            .clone()
            .ok_or_else(|| AlertMutationError::Internal("daemon is not ready".to_string()))?;

        let name = channel.name.clone();
        let ch_save = channel.clone();
        tokio::task::spawn_blocking(move || st.put_alert_channel(ch_save, "api"))
            .await
            .map_err(|e| AlertMutationError::Internal(format!("save alert channel task: {e}")))?
            .map_err(AlertMutationError::from)?;

        self.reload_alert_channels()
            .await
            .map_err(AlertMutationError::Internal)?;

        let saved = self
            .current_alert_channels()
            .into_iter()
            .find(|c| c.name == name)
            .unwrap_or(channel);
        Ok(saved)
    }

    /// Deletes an alert channel, reloads the live alert registry, and
    /// reconciles definitions quietly (ADR-25).
    pub async fn delete_alert_channel(
        &self,
        name: &str,
        remove_references: bool,
    ) -> Result<(), AlertMutationError> {
        let _guard = self.reload_mu.lock().await;
        let _ = self.ready_config().map_err(AlertMutationError::Internal)?;
        let st = self
            .mu
            .lock()
            .store
            .clone()
            .ok_or_else(|| AlertMutationError::Internal("daemon is not ready".to_string()))?;

        let name_owned = name.to_string();
        tokio::task::spawn_blocking(move || {
            st.delete_alert_channel(&name_owned, remove_references, "api")
        })
        .await
        .map_err(|e| AlertMutationError::Internal(format!("delete alert channel task: {e}")))?
        .map_err(AlertMutationError::from)?;

        self.reload_alert_channels()
            .await
            .map_err(AlertMutationError::Internal)?;
        self.reconcile_locked(false)
            .await
            .map_err(AlertMutationError::Internal)?;
        Ok(())
    }

    fn current_alert_channels(&self) -> Vec<AlertChannel> {
        self.mu.lock().alert_channels.clone()
    }

    async fn reload_alert_channels(&self) -> Result<(), String> {
        let st = self
            .mu
            .lock()
            .store
            .clone()
            .ok_or_else(|| "daemon is not ready".to_string())?;
        let channels = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || st.alert_channels()),
        )
        .await
        .map_err(|_| "reload committed alert channels: timed out".to_string())?
        .map_err(|e| format!("reload committed alert channels task: {e}"))?
        .map_err(|e| format!("reload committed alert channels: {e}"))?;

        let registry = alerts::prepare(&channels)?;
        let dispatcher = self
            .alerts
            .read()
            .clone()
            .ok_or_else(|| "alert dispatcher is not ready".to_string())?;
        dispatcher.apply(registry)?;
        self.mu.lock().alert_channels = channels;
        Ok(())
    }

    fn ready_config(&self) -> Result<Config, String> {
        let guard = self.mu.lock();
        if guard.stopping
            || !guard.running
            || guard.cfg.is_none()
            || guard.store.is_none()
            || self.alerts.read().is_none()
            || guard.sched.is_none()
            || guard.superv.is_none()
        {
            return Err("daemon is not ready".to_string());
        }
        Ok(guard.cfg.clone().unwrap())
    }

    /// Called with `reload_mu` held and `self.mu` released.
    async fn reconcile_locked(&self, reload: bool) -> Result<(), String> {
        let defs = self.stored_definitions().await?;
        self.apply_definitions(defs, reload).await
    }

    async fn stored_definitions(&self) -> Result<Vec<Definition>, String> {
        let st = self
            .mu
            .lock()
            .store
            .clone()
            .ok_or_else(|| "daemon is not ready".to_string())?;
        tokio::task::spawn_blocking(move || st.definitions())
            .await
            .map_err(|e| format!("read definitions task: {e}"))?
            .map_err(|e| e.to_string())
    }

    /// Hands `defs` to the scheduler and the supervisor. Called with
    /// `reload_mu` held and `self.mu` released.
    async fn apply_definitions(&self, defs: Vec<Definition>, reload: bool) -> Result<(), String> {
        let (sched, superv) = {
            let guard = self.mu.lock();
            (
                guard
                    .sched
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
                guard
                    .superv
                    .clone()
                    .ok_or_else(|| "daemon is not ready".to_string())?,
            )
        };
        sched
            .reload(defs.clone())
            .await
            .map_err(|e| e.to_string())?;
        if reload {
            superv.reload(defs).await.map_err(|e| e.to_string())
        } else {
            superv.reconcile(defs).await.map_err(|e| e.to_string())
        }
    }

    // ========================================================================
    // Maintenance Loops & Disk Budget (daemon.go, diskbudget.go)
    // ========================================================================

    fn apply_disk_policy(&self, logs: &LogStore, cfg: &config::LogConfig) {
        logs.set_disk_policy(Some(logstore::DiskPolicy {
            dir: self.data_dir.clone(),
            budget_bytes: cfg.disk_budget_bytes(),
            min_free_bytes: cfg.disk_min_free_bytes(),
        }));
        self.log_disk_policy(logs, cfg);
    }

    fn log_disk_policy(&self, logs: &LogStore, cfg: &config::LogConfig) {
        let min_free_mib = cfg.disk_min_free_bytes() >> 20;
        let budget_mib = cfg.disk_budget_bytes() >> 20;
        let q_keep = cfg.quarantine_keep_for;
        let q_max_mib = cfg.quarantine_max_bytes() >> 20;
        match logs.effective_disk_policy() {
            Some((p, total, Some(statfs_err))) => {
                log_info!(
                    "log disk budget: the oldest completed runs' logs are deleted before their retention age when free space on the data directory falls below min_free or log bytes exceed budget (0 = off); quarantine is kept unless a purge policy is set",
                    "min_free_mib" => min_free_mib,
                    "budget_mib" => budget_mib,
                    "quarantine_keep_for_days" => q_keep,
                    "quarantine_max_mib" => q_max_mib,
                    "effective_min_free_mib" => (p.min_free_bytes >> 20),
                    "filesystem_mib" => (total >> 20),
                    "statfs_error" => statfs_err
                );
            }
            Some((p, total, None)) => {
                log_info!(
                    "log disk budget: the oldest completed runs' logs are deleted before their retention age when free space on the data directory falls below min_free or log bytes exceed budget (0 = off); quarantine is kept unless a purge policy is set",
                    "min_free_mib" => min_free_mib,
                    "budget_mib" => budget_mib,
                    "quarantine_keep_for_days" => q_keep,
                    "quarantine_max_mib" => q_max_mib,
                    "effective_min_free_mib" => (p.min_free_bytes >> 20),
                    "filesystem_mib" => (total >> 20)
                );
            }
            None => {
                log_info!(
                    "log disk budget: the oldest completed runs' logs are deleted before their retention age when free space on the data directory falls below min_free or log bytes exceed budget (0 = off); quarantine is kept unless a purge policy is set",
                    "min_free_mib" => min_free_mib,
                    "budget_mib" => budget_mib,
                    "quarantine_keep_for_days" => q_keep,
                    "quarantine_max_mib" => q_max_mib
                );
            }
        }
    }

    fn request_disk_check(&self) {
        self.disk_hint.notify_one();
    }

    async fn retention_loop(&self, cancel: CancellationToken) {
        let mut last_mut_seq: Option<u64> = None;
        let mut last_had_prunable = true;

        if self.profile.defer_startup_sweeps() {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }

        let _ = self
            .maybe_sweep_retention(&cancel, &mut last_mut_seq, &mut last_had_prunable)
            .await;

        let mut interval = tokio::time::interval(Duration::from_secs(3600));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick (we just checked/swept).
        interval.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = interval.tick() => {
                    if self
                        .maybe_sweep_retention(&cancel, &mut last_mut_seq, &mut last_had_prunable)
                        .await
                    {
                        self.request_disk_check();
                    }
                }
            }
        }
    }

    /// Runs `sweep_retention` unless `Profile::Minimal` proves nothing in the
    /// metadata store can be pruned and no mutation occurred since the last check.
    /// Returns `true` if a retention sweep ran.
    async fn maybe_sweep_retention(
        &self,
        cancel: &CancellationToken,
        last_mut_seq: &mut Option<u64>,
        last_had_prunable: &mut bool,
    ) -> bool {
        if !self.profile.is_minimal() {
            self.sweep_retention(cancel).await;
            return true;
        }
        let Some((st, audit_keep)) = ({
            let guard = self.mu.lock();
            match (guard.store.clone(), guard.cfg.as_ref()) {
                (Some(st), Some(cfg)) => Some((st, cfg.storage.audit_keep.max(0) as usize)),
                _ => None,
            }
        }) else {
            return false;
        };

        let seq_before = st.mutations_seq();
        if *last_mut_seq == Some(seq_before) && !*last_had_prunable {
            return false;
        }
        let st_check = Arc::clone(&st);
        let has_prunable = tokio::task::spawn_blocking(move || st_check.has_prunable_rows(audit_keep))
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(true);
        if !has_prunable {
            *last_mut_seq = Some(seq_before);
            *last_had_prunable = false;
            return false;
        }

        self.sweep_retention(cancel).await;

        let seq_after = st.mutations_seq();
        let st_recheck = Arc::clone(&st);
        let still_prunable =
            tokio::task::spawn_blocking(move || st_recheck.has_prunable_rows(audit_keep))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or(true);
        *last_mut_seq = Some(seq_after);
        *last_had_prunable = still_prunable;
        true
    }

    async fn sweep_retention(&self, cancel: &CancellationToken) {
        let (st, logs, storage_cfg) = {
            let guard = self.mu.lock();
            match (guard.store.clone(), guard.logs.clone(), guard.cfg.clone()) {
                (Some(st), Some(logs), Some(cfg)) => (st, logs, cfg.storage),
                _ => return,
            }
        };
        let _timed = TimedGuard::new(Arc::clone(&logs), "retention");

        let defs = {
            let st_c = Arc::clone(&st);
            match tokio::task::spawn_blocking(move || st_c.retention_definitions()).await {
                Ok(Ok(d)) => d,
                Ok(Err(err)) => {
                    log_error!("retention list failed", "error" => err);
                    return;
                }
                Err(err) => {
                    log_error!("retention list panicked", "error" => err);
                    return;
                }
            }
        };

        {
            let st_c = Arc::clone(&st);
            let audit_keep = storage_cfg.audit_keep.max(0) as usize;
            if let Ok(Err(err)) =
                tokio::task::spawn_blocking(move || st_c.prune_metadata(audit_keep)).await
            {
                log_error!("metadata retention failed", "error" => err);
            }
        }

        for def in defs {
            if cancel.is_cancelled() {
                return;
            }
            let keep = if def.keep_runs > 0 {
                def.keep_runs
            } else {
                storage_cfg.keep_runs_default
            };
            let keep_for = if def.keep_for > 0 {
                def.keep_for
            } else {
                storage_cfg.keep_for_default
            };
            let older_than = Some(Utc::now() - chrono::Duration::days(keep_for));
            let mut cursor: Option<RetentionCandidate> = None;

            loop {
                if cancel.is_cancelled() {
                    return;
                }
                let st_c = Arc::clone(&st);
                let def_id = def.id;
                let keep_usize = keep.max(0) as usize;
                let cur_clone = cursor.clone();
                let page = match tokio::task::spawn_blocking(move || {
                    st_c.retention_candidates(
                        def_id,
                        keep_usize,
                        older_than,
                        cur_clone.as_ref(),
                        RETENTION_PAGE_SIZE,
                    )
                })
                .await
                {
                    Ok(Ok(p)) => p,
                    Ok(Err(err)) => {
                        log_error!(
                            "run retention selection failed",
                            "definition" => &def.name,
                            "error" => err
                        );
                        break;
                    }
                    Err(err) => {
                        log_error!(
                            "run retention selection panicked",
                            "definition" => &def.name,
                            "error" => err
                        );
                        break;
                    }
                };
                if page.is_empty() {
                    break;
                }
                let ids: Vec<String> = page.iter().map(|c| c.id.clone()).collect();
                let logs_c = Arc::clone(&logs);
                let c_del = cancel.clone();
                let ids_for_logs = ids.clone();
                let (deletable, del_err) = match logs.io().spawn_blocking(move || {
                    logs_c.delete_runs(&ids_for_logs, Some(&c_del))
                })
                .await
                {
                    Ok(res) => res,
                    Err(err) => (Vec::new(), Some(format!("delete runs task: {err}"))),
                };
                if let Some(err) = del_err {
                    log_error!(
                        "retained log deletion failed",
                        "count" => ids.len(),
                        "error" => err
                    );
                }

                if !deletable.is_empty() {
                    let st_c = Arc::clone(&st);
                    let del_clone = deletable.clone();
                    let batch_res =
                        tokio::task::spawn_blocking(move || st_c.delete_runs(&del_clone)).await;
                    if let Ok(Err(err)) = batch_res {
                        log_error!(
                            "retained run batch deletion failed",
                            "count" => deletable.len(),
                            "error" => err
                        );
                        for id in deletable {
                            if cancel.is_cancelled() {
                                return;
                            }
                            let st_one = Arc::clone(&st);
                            let id_one = id.clone();
                            if let Ok(Err(one_err)) =
                                tokio::task::spawn_blocking(move || st_one.delete_run(&id_one))
                                    .await
                            {
                                log_error!(
                                    "retained run deletion failed",
                                    "run" => &id,
                                    "error" => one_err
                                );
                            }
                        }
                    }
                }

                cursor = page.last().cloned();
                if page.len() < RETENTION_PAGE_SIZE {
                    break;
                }
            }
        }
    }

    fn log_flush_interval(&self) -> Duration {
        let minutes = self
            .mu
            .lock()
            .cfg
            .as_ref()
            .map(|c| c.logs.worker_flush_interval)
            .unwrap_or(15);
        if minutes > 0 {
            Duration::from_secs((minutes as u64).saturating_mul(60))
        } else {
            Duration::from_secs(15 * 60)
        }
    }

    async fn worker_flush_loop(&self, cancel: CancellationToken) {
        let Some(logs) = self.mu.lock().logs.clone() else {
            return;
        };
        let writer_opened = logs.writer_opened_notify();
        let mut interval = self.log_flush_interval();
        let mut next_tick = tokio::time::Instant::now() + interval;
        loop {
            if self.profile.is_minimal() {
                let opened = writer_opened.notified();
                tokio::pin!(opened);
                opened.as_mut().enable();
                if !logs.has_active_writers() && !logs.has_buffer_files() {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        _ = self.maint_wake.notified() => {
                            interval = self.log_flush_interval();
                            next_tick = tokio::time::Instant::now() + interval;
                            continue;
                        }
                        _ = &mut opened => {
                            interval = self.log_flush_interval();
                            next_tick = tokio::time::Instant::now() + interval;
                            continue;
                        }
                    }
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = self.maint_wake.notified() => {
                    let next = self.log_flush_interval();
                    if next != interval {
                        interval = next;
                        next_tick = tokio::time::Instant::now() + interval;
                    }
                }
                _ = tokio::time::sleep_until(next_tick) => {
                    if self.profile.is_minimal()
                        && !logs.has_active_writers()
                        && !logs.has_buffer_files()
                    {
                        interval = self.log_flush_interval();
                        next_tick = tokio::time::Instant::now() + interval;
                        continue;
                    }
                    let start = Instant::now();
                    let logs_c = Arc::clone(&logs);
                    let c1 = cancel.clone();
                    match logs.io().spawn_blocking(move || logs_c.flush_active(Some(&c1))).await {
                        Ok(Ok(())) => {}
                        // `supervise_maintenance` restarts the loop.
                        Err(err) if err.is_panic() => {
                            std::panic::resume_unwind(err.into_panic())
                        }
                        Ok(Err(_)) | Err(_) => return,
                    }
                    let logs_c = Arc::clone(&logs);
                    let c2 = cancel.clone();
                    if let Ok(Err(err)) =
                        logs.io().spawn_blocking(move || logs_c.archive_orphans(Some(&c2))).await
                    {
                        if !cancel.is_cancelled() {
                            log_error!("orphaned log retry failed", "error" => err);
                        }
                    }
                    logs.record_maintenance("worker_flush", start.elapsed());
                    self.request_disk_check();
                    interval = self.log_flush_interval();
                    next_tick = tokio::time::Instant::now() + interval;
                }
            }
        }
    }

    async fn log_prune_loop(&self, cancel: CancellationToken) {
        let use_timerfd = self.profile.use_realtime_timerfd();
        loop {
            let (clock, tz_name) = {
                let guard = self.mu.lock();
                match guard.cfg.as_ref() {
                    Some(c) => (c.logs.db_prune_at.clone(), c.scheduler.timezone.clone()),
                    None => return,
                }
            };
            let now = Utc::now();
            let next = next_daily(now, &clock, &tz_name);
            let until = (next - now).to_std().unwrap_or(Duration::ZERO);
            if use_timerfd && until > Duration::from_secs(30) {
                let woke = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = self.maint_wake.notified() => continue,
                    ok = crate::scheduler::sleep_until_wall_time(next, &cancel, true) => ok,
                };
                if !woke {
                    return;
                }
                if Utc::now() < next {
                    continue;
                }
                self.prune_logs(&cancel).await;
                self.purge_quarantine(&cancel).await;
                if !self.profile.is_minimal()
                    || self
                        .mu
                        .lock()
                        .logs
                        .as_ref()
                        .is_some_and(|l| l.has_io() || l.has_db_attached())
                {
                    self.request_disk_check();
                }
                continue;
            }
            let wait = until.min(Duration::from_secs(3600));
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = self.maint_wake.notified() => continue,
                _ = tokio::time::sleep(wait) => {
                    if Utc::now() < next {
                        continue;
                    }
                    self.prune_logs(&cancel).await;
                    self.purge_quarantine(&cancel).await;
                    self.request_disk_check();
                }
            }
        }
    }

    async fn prune_logs(&self, cancel: &CancellationToken) {
        let (ldb_opt, logs, keep_for, max_size) = {
            let guard = self.mu.lock();
            match (guard.logs.clone(), guard.cfg.as_ref()) {
                (Some(logs), Some(cfg)) => (
                    guard.ldb.clone(),
                    logs,
                    cfg.logs.db_keep_for,
                    cfg.logs.max_size_bytes(),
                ),
                _ => return,
            }
        };
        if ldb_opt.is_none()
            && !logs.has_db_attached()
            && !self.data_dir.join("minicrond-logs.db").exists()
        {
            return;
        }
        let _timed = TimedGuard::new(Arc::clone(&logs), "log_prune");
        let c = cancel.clone();
        let logs_c = Arc::clone(&logs);
        let _ = logs.io().spawn_blocking(move || {
            let Some(ldb) = ldb_opt.or_else(|| logs_c.ensure_db_if_exists()) else {
                return;
            };
            struct CompactGuard {
                ldb: Arc<LogDb>,
                cancel: CancellationToken,
            }
            impl Drop for CompactGuard {
                fn drop(&mut self) {
                    if let Err(err) = self.ldb.compact(Some(&self.cancel)) {
                        if !self.cancel.is_cancelled() {
                            log_error!("log archive compaction failed", "error" => err);
                        }
                    }
                }
            }
            let _compact = CompactGuard {
                ldb: Arc::clone(&ldb),
                cancel: c.clone(),
            };

            if keep_for <= 0 {
                log_error!(
                    "log prune skipped: invalid logs.db_keep_for",
                    "value" => keep_for
                );
                return;
            }
            let cutoff = Utc::now() - chrono::Duration::days(keep_for);
            match ldb.prune(cutoff, Some(&c)) {
                Ok(res) => {
                    if res.runs > 0 {
                        log_info!(
                            "pruned archived logs",
                            "runs" => res.runs,
                            "keep_for" => keep_for
                        );
                    }
                }
                Err(err) => {
                    if !c.is_cancelled() {
                        log_error!("log prune failed", "error" => err);
                    }
                    return;
                }
            }
            if max_size <= 0 {
                return;
            }
            match ldb.prune_to_size(max_size, Some(&c)) {
                Ok(res) => {
                    if res.runs > 0 {
                        log_warn!(
                            "pruned oldest archived logs to fit logs.db_max_size",
                            "runs" => res.runs,
                            "max_size_mib" => (max_size >> 20)
                        );
                    }
                }
                Err(err) => {
                    if !c.is_cancelled() {
                        log_error!("log size prune failed", "error" => err);
                    }
                }
            }
        })
        .await;
    }

    async fn purge_quarantine(&self, cancel: &CancellationToken) {
        let (logs, policy) = {
            let guard = self.mu.lock();
            match (guard.logs.clone(), guard.cfg.as_ref()) {
                (Some(logs), Some(cfg)) => (
                    logs,
                    logstore::QuarantinePolicy {
                        keep_for: cfg.logs.quarantine_keep_duration(),
                        max_bytes: cfg.logs.quarantine_max_bytes(),
                    },
                ),
                _ => return,
            }
        };
        if !policy.enabled() {
            return;
        }
        if self.profile.is_minimal()
            && !logs.has_io()
            && !logs.root().join(logstore::QUARANTINE_DIR).exists()
        {
            return;
        }
        let _timed = TimedGuard::new(Arc::clone(&logs), "quarantine_purge");
        let c = cancel.clone();
        let logs_c = Arc::clone(&logs);
        if let Ok(Err(err)) = logs.io().spawn_blocking(move || {
            logs_c.purge_quarantine(policy, SystemTime::now(), Some(&c))
        })
        .await
        {
            if !cancel.is_cancelled() {
                log_error!("quarantine purge failed", "error" => err);
            }
        }
    }

    async fn disk_budget_loop(&self, cancel: CancellationToken) {
        if !self.profile.defer_startup_sweeps() {
            self.request_disk_check(); // one pass at startup
        } else {
            let has_budget = self
                .mu
                .lock()
                .cfg
                .as_ref()
                .is_some_and(|c| c.logs.disk_budget > 0);
            if has_budget {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {
                        self.request_disk_check();
                    }
                }
            }
        }
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = self.disk_hint.notified() => {}
            }
            self.enforce_disk_budget(&cancel).await;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(self.disk_check_cooldown) => {}
            }
        }
    }

    async fn enforce_disk_budget(&self, cancel: &CancellationToken) {
        #[cfg(test)]
        {
            let hook = self.disk_pass_hook.lock().clone();
            if let Some(hook) = hook {
                let c = cancel.clone();
                let _ = tokio::task::spawn_blocking(move || hook(c)).await;
                return;
            }
        }
        let Some(logs) = self.mu.lock().logs.clone() else {
            return;
        };
        let start = Instant::now();
        let logs_c = Arc::clone(&logs);
        let c = cancel.clone();
        let res = logs.io().spawn_blocking(move || logs_c.enforce_disk_budget(Some(&c))).await;
        if let Ok((st, err)) = res {
            if let Some(err) = err {
                if !cancel.is_cancelled() {
                    log_error!("log disk budget pass failed", "error" => err);
                }
            }
            if st.enabled {
                logs.record_maintenance("disk_budget", start.elapsed());
            }
        }
    }
}

// ============================================================================
// Helpers
// ============================================================================

struct TimedGuard {
    logs: Arc<LogStore>,
    name: &'static str,
    start: Instant,
}

impl TimedGuard {
    fn new(logs: Arc<LogStore>, name: &'static str) -> Self {
        Self {
            logs,
            name,
            start: Instant::now(),
        }
    }
}

impl Drop for TimedGuard {
    fn drop(&mut self) {
        self.logs
            .record_maintenance(self.name, self.start.elapsed());
    }
}

/// Runs one maintenance loop and restarts it with capped exponential backoff
/// (`1s`..`5m`) when it panics, resetting backoff to `1s` if it ran `> 10m` (ADR-16).
async fn supervise_maintenance<F>(cancel: CancellationToken, name: &'static str, mut loop_fn: F)
where
    F: FnMut(CancellationToken) -> Pin<Box<dyn Future<Output = ()> + Send>>,
{
    let mut backoff = Duration::from_secs(1);
    while !cancel.is_cancelled() {
        let started = Instant::now();
        let res = CatchUnwindFuture(AssertUnwindSafe(loop_fn(cancel.clone()))).await;
        if res.is_ok() || cancel.is_cancelled() {
            return;
        }
        let (msg, stack) = res.unwrap_err();
        if started.elapsed() > Duration::from_secs(600) {
            backoff = Duration::from_secs(1);
        }
        log_error!(
            "maintenance loop failed; restarting it",
            "loop" => name,
            "error" => format!("panic: {msg}"),
            "restart_in" => format!("{}s", backoff.as_secs()),
            "stack" => stack
        );
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(Duration::from_secs(300));
    }
}

fn queue_options(q: &config::QueueConfig) -> executor::QueueOptions {
    executor::QueueOptions {
        disabled: !q.on(),
        max_items: q.max_items,
        max_per_job: q.max_per_job,
        max_bytes: q.max_bytes_bytes(),
        max_age: Duration::from_secs(q.max_age.max(0) as u64),
        drain_rate: q.drain_rate,
        max_pending_retries: q.max_pending_retries.max(0) as usize,
        max_finalizers: 0,
    }
}

fn validate_alert_references(
    defs: &[Definition],
    channels: &[AlertChannel],
) -> Result<(), String> {
    let available: HashSet<&str> = channels.iter().map(|c| c.name.as_str()).collect();
    for def in defs {
        if let Some(alerts) = def.alerts.as_deref() {
            for name in alerts {
                if !available.contains(name.as_str()) {
                    return Err(format!("{}.alerts: unknown channel {:?}", def.name, name));
                }
            }
        }
    }
    Ok(())
}

/// Returns the next occurrence of the `"HH:MM"` local wall-clock time in
/// `tz_name` strictly after `now`, preserving wall-clock time across DST.
fn next_daily(now: DateTime<Utc>, clock: &str, tz_name: &str) -> DateTime<Utc> {
    let tz = cron::parse_timezone(tz_name).unwrap_or(Zone::UTC);
    let (mut hour, mut minute) = (3u32, 30u32);
    if let Some((hh, mm)) = clock.split_once(':') {
        if let Ok(h) = hh.parse::<u32>() {
            if h <= 23 {
                hour = h;
            }
        }
        if let Ok(m) = mm.parse::<u32>() {
            if m <= 59 {
                minute = m;
            }
        }
    }
    let local = now.with_timezone(&tz);
    let today = local.date_naive();
    let candidate = date_in_tz(today, hour, minute, tz);
    if candidate > now {
        candidate
    } else {
        let tomorrow = today.succ_opt().unwrap_or(today);
        date_in_tz(tomorrow, hour, minute, tz)
    }
}

fn date_in_tz(date: NaiveDate, hour: u32, minute: u32, tz: Zone) -> DateTime<Utc> {
    let naive = date.and_hms_opt(hour, minute, 0).expect("valid HH:MM");
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => dt.with_timezone(&Utc),
        LocalResult::Ambiguous(earliest, _) => earliest.with_timezone(&Utc),
        LocalResult::None => {
            // Spring-forward gap: match Go's `time.Date` by applying the
            // pre-transition offset so wall time rolls forward past the gap.
            let before = naive - chrono::Duration::hours(1);
            let pre_offset: FixedOffset = match tz.from_local_datetime(&before) {
                LocalResult::Single(dt) => dt.offset().fix(),
                LocalResult::Ambiguous(earliest, _) => earliest.offset().fix(),
                LocalResult::None => FixedOffset::east_opt(0).expect("UTC offset"),
            };
            pre_offset
                .from_local_datetime(&naive)
                .earliest()
                .map(|dt| dt.with_timezone(&Utc))
                .unwrap_or_else(|| Utc.from_utc_datetime(&naive))
        }
    }
}

/// Runs a blocking teardown step and leaves it behind after `limit`. That sets
/// `stuck`, so later steps do not wait for the same disk. The files it would
/// have closed are recovered at the next start.
async fn teardown_step(
    what: &str,
    limit: Duration,
    stuck: &AtomicBool,
    step: impl FnOnce() -> Result<(), String> + Send + 'static,
) -> Result<(), String> {
    match tokio::time::timeout(limit, tokio::task::spawn_blocking(step)).await {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => Err(format!("{what} task: {err}")),
        Err(_) => {
            log_error!(
                "shutdown step did not finish in time; exiting without it, the next start recovers",
                "step" => what
            );
            stuck.store(true, Ordering::Release);
            Err(format!("{what}: timed out"))
        }
    }
}

fn remaining_capped(overall_deadline: Instant, stage_cap: Duration) -> Duration {
    overall_deadline
        .saturating_duration_since(Instant::now())
        .min(stage_cap)
}

fn has_any_log_archive_files(data_dir: &Path) -> bool {
    fs::read_dir(data_dir.join(crate::logdb::FILES_DIR_NAME))
        .ok()
        .and_then(|mut it| it.next())
        .is_some()
}

fn join_results(a: Result<(), String>, b: Result<(), String>) -> Result<(), String> {
    match (a, b) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(e), Ok(())) | (Ok(()), Err(e)) => Err(e),
        (Err(e1), Err(e2)) => Err(format!("{e1}; {e2}")),
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper::Request;
    use hyper_util::rt::TokioIo;
    use tempfile::TempDir;
    use tokio::net::UnixStream;

    async fn unix_http_request(
        sock: &Path,
        method: &str,
        uri: &str,
        body: Option<&str>,
    ) -> (u16, String) {
        let stream = UnixStream::connect(sock)
            .await
            .expect("connect unix socket");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
            .await
            .expect("http1 handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("Host", "localhost");
        if body.is_some() {
            builder = builder.header("Content-Type", "application/json");
        }
        let req = builder
            .body(Full::new(Bytes::from(
                body.unwrap_or_default().to_string(),
            )))
            .expect("build request");
        let resp = sender.send_request(req).await.expect("send request");
        let status = resp.status().as_u16();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    async fn wait_until_ready(d: &Daemon, done: &mut JoinHandle<Result<(), String>>) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if d.mu.lock().running {
                return;
            }
            if done.is_finished() {
                let res = done.await.expect("join daemon task");
                panic!("daemon exited before becoming ready: {res:?}");
            }
            assert!(
                Instant::now() < deadline,
                "daemon did not become ready within 10s"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    fn write_config(path: &Path, content: &str) {
        fs::write(path, content).expect("write config");
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }

    // ------------------------------------------------------------------------
    // Unit tests: data dir, DST next_daily, AlertPark, supervise_maintenance
    // ------------------------------------------------------------------------

    #[test]
    fn test_ensure_private_data_dir_and_symlink_rejection() {
        let tmp = TempDir::new().unwrap();

        // Empty 0755 dir containing only lost+found is tightened to 0700.
        let empty = tmp.path().join("volume");
        fs::create_dir(&empty).unwrap();
        fs::create_dir(empty.join("lost+found")).unwrap();
        fs::set_permissions(&empty, fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_data_dir(&empty).expect("empty 0755 dir should be tightened");
        let perm = fs::metadata(&empty).unwrap().permissions().mode() & 0o777;
        assert_eq!(perm, 0o700);

        // Non-empty 0755 dir is refused without modifying permissions.
        let used = tmp.path().join("used");
        fs::create_dir(&used).unwrap();
        fs::write(used.join("minicrond.db"), b"").unwrap();
        fs::set_permissions(&used, fs::Permissions::from_mode(0o755)).unwrap();
        let err = ensure_private_data_dir(&used).unwrap_err();
        assert!(err.contains("chmod 700"), "unexpected error: {err}");
        let perm = fs::metadata(&used).unwrap().permissions().mode() & 0o777;
        assert_eq!(perm, 0o755);

        // Tightened manually -> accepted.
        fs::set_permissions(&used, fs::Permissions::from_mode(0o700)).unwrap();
        ensure_private_data_dir(&used).expect("private dir should be accepted");

        // Symlink data_dir is rejected by acquire_lock.
        let link = tmp.path().join("link-data");
        std::os::unix::fs::symlink(&used, &link).unwrap();
        let err = acquire_lock(&link).err().expect("symlink must be rejected");
        assert!(err.contains("symlink"), "unexpected error: {err}");
    }

    #[test]
    fn test_next_daily_preserves_wall_clock_across_dst() {
        let tz = Zone::load("America/New_York").unwrap();
        for (y, m, d, ny, nm, nd) in [
            (2026, 3, 7, 2026, 3, 8),   // spring forward
            (2026, 10, 31, 2026, 11, 1), // fall back
        ] {
            let now = tz
                .with_ymd_and_hms(y, m, d, 12, 0, 0)
                .single()
                .unwrap()
                .with_timezone(&Utc);
            let got = next_daily(now, "03:30", "America/New_York");
            let want = tz
                .with_ymd_and_hms(ny, nm, nd, 3, 30, 0)
                .single()
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(got, want, "DST mismatch after {now}");
        }

        // Before target time today returns today.
        let early = Utc.with_ymd_and_hms(2026, 6, 15, 1, 0, 0).unwrap();
        let got = next_daily(early, "03:30", "UTC");
        assert_eq!(got, Utc.with_ymd_and_hms(2026, 6, 15, 3, 30, 0).unwrap());

        // Invalid clock falls back to 03:30.
        let got_bad = next_daily(early, "bad", "Not/AZone");
        assert_eq!(
            got_bad,
            Utc.with_ymd_and_hms(2026, 6, 15, 3, 30, 0).unwrap()
        );
    }

    #[test]
    fn test_alert_park_writes_after_run_stored_and_is_bounded() {
        let tmp = TempDir::new().unwrap();
        let st = Store::open(tmp.path(), sqlite::Options::default()).unwrap();
        let def = st
            .put_definition(
                Definition {
                    name: "job".to_string(),
                    kind: model::KIND_JOB.to_string(),
                    ..Default::default()
                },
                0,
                "test",
            )
            .unwrap();

        let pending = Arc::new(parking_lot::Mutex::new(HashSet::from([
            "deferred".to_string(),
        ])));
        let pending_c = Arc::clone(&pending);
        let p = AlertPark::new(
            Arc::clone(&st),
            Arc::new(move |id| pending_c.lock().contains(id)),
        );

        p.record(vec![AlertUpdate {
            run_id: "deferred".to_string(),
            channel: "ops".to_string(),
            status: "queued".to_string(),
            attempts: 0,
            last_error: String::new(),
            at: None,
        }])
        .unwrap();
        p.record(vec![AlertUpdate {
            run_id: "deferred".to_string(),
            channel: "ops".to_string(),
            status: "sent".to_string(),
            attempts: 1,
            last_error: String::new(),
            at: None,
        }])
        .unwrap();
        // Run with no pending history is discarded without error.
        p.record(vec![AlertUpdate {
            run_id: "gone".to_string(),
            channel: "ops".to_string(),
            status: "sent".to_string(),
            attempts: 1,
            last_error: String::new(),
            at: None,
        }])
        .unwrap();
        assert_eq!(p.mu.lock().count, 2);

        st.create_run(&model::Run {
            id: "deferred".to_string(),
            definition_id: def.id,
            job: def.name.clone(),
            kind: def.kind.clone(),
            status: "pending".to_string(),
            trigger: "schedule".to_string(),
            queued_at: Utc::now(),
            ..Default::default()
        })
        .unwrap();
        pending.lock().remove("deferred");
        p.run_stored("deferred");

        let got = st.run_alerts("deferred").unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].status, "sent");
        assert_eq!(got[0].attempts, 1);
        assert_eq!(p.mu.lock().count, 0);
        assert!(p.mu.lock().by_run.is_empty());

        // Bounded at MAX_PARKED_ALERTS.
        let p2 = AlertPark::new(Arc::clone(&st), Arc::new(|_| true));
        let updates: Vec<AlertUpdate> = (0..MAX_PARKED_ALERTS + 10)
            .map(|_| AlertUpdate {
                run_id: "r".to_string(),
                channel: "ops".to_string(),
                status: "queued".to_string(),
                attempts: 0,
                last_error: String::new(),
                at: None,
            })
            .collect();
        p2.record(updates).unwrap();
        assert_eq!(p2.mu.lock().count, MAX_PARKED_ALERTS);
        let _ = st.close();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_supervise_maintenance_restarts_after_panic() {
        let cancel = CancellationToken::new();
        let runs = Arc::new(AtomicUsize::new(0));
        let runs_c = Arc::clone(&runs);
        let cancel_c = cancel.clone();

        let h = tokio::spawn(async move {
            supervise_maintenance(cancel_c, "panic-test", move |c| {
                let runs = Arc::clone(&runs_c);
                Box::pin(async move {
                    let n = runs.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        panic!("boom once");
                    }
                    c.cancel();
                })
            })
            .await;
        });

        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("supervise_maintenance did not recover")
            .expect("join");
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }

    // ------------------------------------------------------------------------
    // Integration tests (including single-threaded Tokio runtime = taskset -c 0)
    // ------------------------------------------------------------------------

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_full_lifecycle_current_thread() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        let sock = data_dir.join("minicrond.sock");

        // Pick an ephemeral free port (config validation requires 1..=65535).
        let free_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        write_config(
            &cfg_path,
            &format!(
                r#"
[server]
bind = "127.0.0.1:{free_port}"
tcp_enabled = true
unix_socket = true

[[job]]
name = "hello"
schedule = "0 0 1 1 *"
command = "echo hello-from-job"

[[worker]]
name = "sleeper"
command = "sleep 30"
grace = 2
"#
            ),
        );

        let cancel = CancellationToken::new();
        let d = Daemon::with_version(cfg_path, data_dir.clone(), "0.10.4-test");
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });

        wait_until_ready(&d, &mut done).await;

        // initial-token written with 0600 permissions when TCP is enabled.
        let tok_path = data_dir.join("initial-token");
        let tok_meta = fs::metadata(&tok_path).expect("initial-token must exist");
        assert_eq!(tok_meta.permissions().mode() & 0o777, 0o600);
        let tok_text = fs::read_to_string(&tok_path).unwrap();
        assert!(tok_text.ends_with('\n') && tok_text.trim().len() >= 32);

        // /readyz over Unix socket returns 200.
        let (status, body) = unix_http_request(&sock, "GET", "/readyz", None).await;
        assert_eq!(status, 200, "readyz body: {body}");

        // Create an API-owned job (also exercises reconcile hook) and trigger it.
        let (status, body) = unix_http_request(
            &sock,
            "POST",
            "/api/v1/jobs",
            Some(r#"{"name":"api-hello","kind":"job","command":"echo hello-from-job"}"#),
        )
        .await;
        assert_eq!(status, 200, "create job body: {body}");

        let (status, body) =
            unix_http_request(&sock, "POST", "/api/v1/jobs/api-hello/trigger", None).await;
        assert_eq!(status, 202, "trigger body: {body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let run_id = v["run_id"]
            .as_str()
            .or_else(|| v["run"]["run_id"].as_str())
            .expect("run_id in trigger response")
            .to_string();

        let exec = d.mu.lock().exec.clone().unwrap();
        tokio::time::timeout(Duration::from_secs(5), exec.wait_run(&run_id))
            .await
            .expect("job run did not complete");

        let (status, body) =
            unix_http_request(&sock, "GET", &format!("/api/v1/runs/{run_id}"), None).await;
        assert_eq!(status, 200, "run body: {body}");
        let rv: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(rv["status"], "succeeded");

        let (status, log_body) =
            unix_http_request(&sock, "GET", &format!("/api/v1/runs/{run_id}/log/raw"), None).await;
        assert_eq!(status, 200, "log body: {log_body}");
        assert!(
            log_body.contains("hello-from-job"),
            "expected job stdout in raw log: {log_body:?}"
        );

        // Worker supervision keeps sleeper active.
        let superv = d.mu.lock().superv.clone().unwrap();
        let w_deadline = Instant::now() + Duration::from_secs(5);
        while !superv.state("sleeper").active {
            assert!(Instant::now() < w_deadline, "worker did not become active");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Clean fast shutdown (< 1s for clean SIGTERM exit).
        let st = d.mu.lock().store.clone().unwrap();
        let shut_start = Instant::now();
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_secs(5), done)
            .await
            .expect("shutdown timed out")
            .expect("join");
        assert!(res.is_ok(), "shutdown failed: {res:?}");
        assert!(
            shut_start.elapsed() < Duration::from_secs(1),
            "shutdown too slow: {:?}",
            shut_start.elapsed()
        );

        // Metadata DB must be closed after clean shutdown.
        assert!(
            st.definitions().is_err(),
            "metadata database still open after clean shutdown"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_init_success_and_failure_abort() {
        let tmp = TempDir::new().unwrap();
        let marker = tmp.path().join("init-ran");
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");

        // 1. Successful [[init]] runs before daemon becomes ready.
        write_config(
            &cfg_path,
            &format!(
                r#"
[server]
tcp_enabled = false

[[init]]
name = "setup"
command = "echo ok > {}"
"#,
                marker.display()
            ),
        );
        let cancel = CancellationToken::new();
        let d = Daemon::new(cfg_path.clone(), data_dir.clone());
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;
        assert!(marker.exists(), "init task did not execute before ready");
        cancel.cancel();
        assert!(done.await.unwrap().is_ok());

        // 2. Failing [[init]] aborts startup and releases lock cleanly.
        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false

[[init]]
name = "migrate"
command = "exit 1"
"#,
        );
        let d2 = Daemon::new(cfg_path, data_dir.clone());
        let err = d2
            .run(CancellationToken::new())
            .await
            .expect_err("failing init must abort startup");
        assert!(
            err.contains("init migrate") && err.contains("failed"),
            "unexpected init failure error: {err}"
        );

        // Lock must have been released on abort.
        let mut lock = acquire_lock(&data_dir).expect("lock should be released after init abort");
        lock.release().unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_hot_reload_and_restart_required_rejection() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        let sock = data_dir.join("minicrond.sock");

        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false

[scheduler]
max_concurrent_runs = 4
shutdown_grace = 5

[[job]]
name = "j1"
schedule = "0 0 1 1 *"
command = "true"
"#,
        );

        let cancel = CancellationToken::new();
        let d = Daemon::new(cfg_path.clone(), data_dir);
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;

        // Reloadable change succeeds (adds job j2 + updates shutdown_grace & durability).
        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false

[scheduler]
max_concurrent_runs = 4
shutdown_grace = 12

[logs]
durability = "frame"

[[job]]
name = "j1"
schedule = "0 0 1 1 *"
command = "true"

[[job]]
name = "j2"
schedule = "0 0 1 1 *"
command = "true"
"#,
        );
        let (status, body) =
            unix_http_request(&sock, "POST", "/api/v1/daemon/reload", None).await;
        assert_eq!(status, 200, "reload body: {body}");
        assert_eq!(d.mu.lock().cfg.as_ref().unwrap().scheduler.shutdown_grace, 12);

        // Restart-required change rejected with exact Go error.
        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false

[scheduler]
max_concurrent_runs = 8
shutdown_grace = 12
"#,
        );
        let err = d.reload().await.expect_err("must reject max_concurrent_runs change");
        assert!(
            err.contains("scheduler.max_concurrent_runs and logs.max_line require daemon restart"),
            "unexpected reload error: {err}"
        );

        let (status, body) =
            unix_http_request(&sock, "POST", "/api/v1/daemon/reload", None).await;
        assert_eq!(status, 422, "expected 422 for restart-required: {body}");

        cancel.cancel();
        assert!(done.await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_alert_channel_save_delete_and_reconcile() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        let sock = data_dir.join("minicrond.sock");

        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false
"#,
        );

        let cancel = CancellationToken::new();
        let d = Daemon::new(cfg_path.clone(), data_dir);
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;

        // Save Telegram channel via API.
        let (status, body) = unix_http_request(
            &sock,
            "PUT",
            "/api/v1/alert-channels/ops",
            Some(r#"{"type":"telegram","bot_token":"123456:secret","chat_id":"-1001"}"#),
        )
        .await;
        assert_eq!(status, 200, "save channel body: {body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["name"], "ops");
        assert_eq!(v["has_bot_token"], true);
        assert!(v.get("bot_token").is_none());

        // List channels returns ops.
        let (status, body) = unix_http_request(&sock, "GET", "/api/v1/alert-channels", None).await;
        assert_eq!(status, 200, "list channels body: {body}");
        assert!(body.contains("\"ops\""), "list body: {body}");

        // Create an API job referencing ops.
        let (status, body) = unix_http_request(
            &sock,
            "POST",
            "/api/v1/jobs",
            Some(r#"{"name":"alerted","kind":"job","command":"true","alerts":["ops"]}"#),
        )
        .await;
        assert_eq!(status, 200, "create job body: {body}");

        // Delete without remove_from_definitions fails with 409 channel_referenced.
        let (status, body) =
            unix_http_request(&sock, "DELETE", "/api/v1/alert-channels/ops", None).await;
        assert_eq!(status, 409, "expected 409 referenced: {body}");

        // Delete with remove_from_definitions=true succeeds and reconciles.
        let (status, body) = unix_http_request(
            &sock,
            "DELETE",
            "/api/v1/alert-channels/ops?remove_from_definitions=true",
            None,
        )
        .await;
        assert_eq!(status, 200, "delete channel body: {body}");
        assert!(d.current_alert_channels().is_empty());

        cancel.cancel();
        assert!(done.await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_duplicate_instance_lock_rejected() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");

        write_config(&cfg_path, "[server]\ntcp_enabled = false\n");

        let cancel1 = CancellationToken::new();
        let d1 = Daemon::new(cfg_path.clone(), data_dir.clone());
        let d1_run = Arc::clone(&d1);
        let c1_run = cancel1.clone();
        let mut done1 = tokio::spawn(async move { d1_run.run(c1_run).await });
        wait_until_ready(&d1, &mut done1).await;

        // Second daemon on the same data_dir is rejected immediately.
        let d2 = Daemon::new(cfg_path.clone(), data_dir.clone());
        let err = d2
            .run(CancellationToken::new())
            .await
            .expect_err("duplicate daemon must be rejected");
        assert!(
            err.contains("locked by another daemon"),
            "unexpected lock error: {err}"
        );

        // Shut down first daemon; third daemon can now acquire the lock.
        cancel1.cancel();
        assert!(done1.await.unwrap().is_ok());

        let cancel3 = CancellationToken::new();
        let d3 = Daemon::new(cfg_path, data_dir);
        let d3_run = Arc::clone(&d3);
        let c3_run = cancel3.clone();
        let mut done3 = tokio::spawn(async move { d3_run.run(c3_run).await });
        wait_until_ready(&d3, &mut done3).await;
        cancel3.cancel();
        assert!(done3.await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_readonly_data_dir_keeps_jobs_running() {
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let tmp = TempDir::new().unwrap();
        let data_dir = tmp.path().join("data");
        let marker = tmp.path().join("ticks");
        let cfg_path = tmp.path().join("minicrond.toml");
        write_config(
            &cfg_path,
            &format!(
                "[server]\ntcp_enabled = false\n[[job]]\nname = 'tick'\nschedule = '@every 1s'\ncommand = 'echo x >> {}'\n",
                marker.display()
            ),
        );

        let count_ticks = || -> usize {
            fs::read_to_string(&marker)
                .map(|s| s.lines().count())
                .unwrap_or(0)
        };

        // First boot creates DB and runs at least 1 tick.
        {
            let cancel = CancellationToken::new();
            let d = Daemon::new(cfg_path.clone(), data_dir.clone());
            let d_run = Arc::clone(&d);
            let c_run = cancel.clone();
            let done = tokio::spawn(async move { d_run.run(c_run).await });
            let deadline = Instant::now() + Duration::from_secs(10);
            while count_ticks() < 1 {
                assert!(Instant::now() < deadline, "first run job did not fire");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            cancel.cancel();
            assert!(done.await.unwrap().is_ok());
        }

        // Remove minicrond.lock and make data_dir and subdirs 0500 (read-only).
        fs::remove_file(data_dir.join("minicrond.lock")).unwrap();
        let mut dirs = vec![data_dir.clone()];
        if let Ok(entries) = fs::read_dir(&data_dir) {
            for e in entries.flatten() {
                if e.path().is_dir() {
                    dirs.push(e.path());
                }
            }
        }
        for p in &dirs {
            fs::set_permissions(p, fs::Permissions::from_mode(0o500)).unwrap();
        }
        // Restore writable perms on drop so TempDir cleanup succeeds.
        struct RestorePerms(Vec<PathBuf>);
        impl Drop for RestorePerms {
            fn drop(&mut self) {
                for p in &self.0 {
                    let _ = fs::set_permissions(p, fs::Permissions::from_mode(0o700));
                }
            }
        }
        let _restore = RestorePerms(dirs);

        let before = count_ticks();
        let cancel = CancellationToken::new();
        let d = Daemon::new(cfg_path, data_dir);
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let done = tokio::spawn(async move { d_run.run(c_run).await });
        let deadline = Instant::now() + Duration::from_secs(10);
        while count_ticks() < before + 2 {
            assert!(Instant::now() < deadline, "read-only job did not fire");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cancel.cancel();
        assert!(done.await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_stuck_maintenance_loop_keeps_databases_open() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        write_config(&cfg_path, "[server]\ntcp_enabled = false\n");

        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let started_c = Arc::clone(&started);
        let release_c = Arc::clone(&release);

        let mut d_raw = Daemon {
            config_path: cfg_path,
            data_dir,
            version: "test".to_string(),
            profile: Profile::Default,
            reload_mu: AsyncMutex::new(()),
            mu: parking_lot::Mutex::new(DaemonState::default()),
            alerts: parking_lot::RwLock::new(None),
            disk_hint: Arc::new(Notify::new()),
            maint_wake: Arc::new(Notify::new()),
            executor_shutdown_budget: Profile::Default.executor_shutdown_budget(),
            maintenance_join_budget: Duration::from_millis(250),
            disk_check_cooldown: DEFAULT_DISK_CHECK_COOLDOWN,
            extra_maintenance_loop: parking_lot::Mutex::new(None),
            disk_pass_hook: parking_lot::Mutex::new(None),
        };
        *d_raw.extra_maintenance_loop.get_mut() = Some(Arc::new(move |_cancel| {
            let s = Arc::clone(&started_c);
            let r = Arc::clone(&release_c);
            Box::pin(async move {
                s.notify_one();
                // Deliberately ignore cancellation until test releases us.
                r.notified().await;
            })
        }));
        let d = Arc::new(d_raw);

        let cancel = CancellationToken::new();
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;

        let st = d.mu.lock().store.clone().unwrap();
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("extra maintenance loop did not start");

        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_secs(10), done)
            .await
            .expect("shutdown hung")
            .expect("join");
        assert!(
            res.is_err(),
            "shutdown must report error when a maintenance loop is stuck"
        );
        // Metadata DB must remain open!
        st.definitions()
            .expect("metadata DB was closed under stuck maintenance loop");

        release.notify_one();
        let _ = st.close();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_daemon_shutdown_bounded_while_reload_waits_on_worker() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        let write = |cmd: &str| {
            write_config(
                &cfg_path,
                &format!(
                    "[server]\ntcp_enabled = false\n[[worker]]\nname = 'w'\ncommand = \"{cmd}\"\ngrace = 30\n"
                ),
            );
        };
        write("trap '' TERM; sleep 60");

        let d = Arc::new(Daemon {
            config_path: cfg_path.clone(),
            data_dir,
            version: "test".to_string(),
            profile: Profile::Default,
            reload_mu: AsyncMutex::new(()),
            mu: parking_lot::Mutex::new(DaemonState::default()),
            alerts: parking_lot::RwLock::new(None),
            disk_hint: Arc::new(Notify::new()),
            maint_wake: Arc::new(Notify::new()),
            executor_shutdown_budget: Duration::from_secs(1),
            maintenance_join_budget: Profile::Default.maintenance_join_budget(),
            disk_check_cooldown: DEFAULT_DISK_CHECK_COOLDOWN,
            extra_maintenance_loop: parking_lot::Mutex::new(None),
            disk_pass_hook: parking_lot::Mutex::new(None),
        });

        let cancel = CancellationToken::new();
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;

        let superv = d.mu.lock().superv.clone().unwrap();
        let w_deadline = Instant::now() + Duration::from_secs(5);
        while !superv.state("w").active {
            assert!(Instant::now() < w_deadline, "worker did not become active");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        write("trap '' TERM; sleep 61");
        let d_rel = Arc::clone(&d);
        let reload_handle = tokio::spawn(async move { d_rel.reload().await });
        tokio::time::sleep(Duration::from_millis(300)).await;

        let began = Instant::now();
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(15), done)
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "daemon shutdown blocked {:?} waiting for reload",
                    began.elapsed()
                )
            })
            .expect("join daemon");
        let _ = tokio::time::timeout(Duration::from_secs(5), reload_handle)
            .await
            .expect("reload never returned after shutdown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_minimal_profile_lifecycle_lazy_subsystems_schema_and_bounded_shutdown() {
        let tmp = TempDir::new().unwrap();
        let cfg_path = tmp.path().join("minicrond.toml");
        let data_dir = tmp.path().join("data");
        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false
unix_socket = true

[defaults]
env_base = "inherit"

[[job]]
name = "zz-daily"
schedule = "0 3 * * *"
command = "echo daily"
"#,
        );

        let d = Daemon::new_with_profile(cfg_path.clone(), data_dir.clone(), Profile::Minimal);
        let cancel = CancellationToken::new();
        let d_run = Arc::clone(&d);
        let c_run = cancel.clone();
        let mut done = tokio::spawn(async move { d_run.run(c_run).await });
        wait_until_ready(&d, &mut done).await;

        // While idle under Profile::Minimal: LogIo is not started, LogDb is not
        // opened, and minicrond-logs.db is not even created on disk.
        let logs = d.mu.lock().logs.clone().unwrap();
        assert!(!logs.has_io(), "idle minimal daemon must not spawn LogIo");
        assert!(!logs.has_db_attached(), "idle minimal daemon must not open LogDb");
        assert!(!data_dir.join("minicrond-logs.db").exists());

        // Reload works cleanly without spurious restart_required_diff.
        d.reload().await.expect("minimal profile reload");

        // Verify metadata DB schema identity (exact 10 tables, MCRN app_id, v1).
        let db_path = data_dir.join("minicrond.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let (app_id, ver) = sqlite::schema_id(&conn).unwrap();
        assert_eq!(app_id, sqlite::METADATA_APP_ID);
        assert_eq!(ver, sqlite::SCHEMA_VERSION);
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
            .unwrap();
        let tables: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            tables,
            vec![
                "alert_channels",
                "alert_deliveries",
                "audit",
                "definition_revisions",
                "definitions",
                "exec_queue",
                "idempotency",
                "meta",
                "runs",
                "schedule_state",
            ]
        );
        drop(stmt);
        drop(conn);

        // Trigger the job over the real Unix socket and verify /healthz,
        // /api/v1/jobs, log capture, and lazy archival work cleanly.
        let sock = data_dir.join("minicrond.sock");
        let (st_hz, hz_body) = unix_http_request(&sock, "GET", "/healthz", None).await;
        assert_eq!(st_hz, 200);
        assert_eq!(hz_body, "ok\n");
        let (st_jobs, _) = unix_http_request(&sock, "GET", "/api/v1/jobs", None).await;
        assert_eq!(st_jobs, 200);
        let (st_create, create_body) = unix_http_request(
            &sock,
            "POST",
            "/api/v1/jobs",
            Some(r#"{"name":"user-echo","kind":"job","command":"echo minimal-ok"}"#),
        )
        .await;
        assert_eq!(st_create, 200, "body={create_body}");
        let (st_trig, trig_body) =
            unix_http_request(&sock, "POST", "/api/v1/jobs/user-echo/trigger", None).await;
        assert_eq!(st_trig, 202, "body={trig_body}");
        let trig_json: serde_json::Value = serde_json::from_str(&trig_body).unwrap();
        let run_id = trig_json["run_id"].as_str().unwrap().to_string();

        let exec = d.mu.lock().exec.clone().unwrap();
        tokio::time::timeout(Duration::from_secs(5), exec.wait_run(&run_id))
            .await
            .expect("triggered run finishes");
        let (st_log, log_body) = unix_http_request(
            &sock,
            "GET",
            &format!("/api/v1/runs/{run_id}/log"),
            None,
        )
        .await;
        assert_eq!(st_log, 200, "body={log_body}");
        assert!(log_body.contains("bWluaW1hbC1vaw"), "body={log_body}");

        // Add an uncooperative worker (ignores SIGTERM, grace=30s) and verify
        // Profile::Minimal's default shutdown_grace=5s + 7s budget stops cleanly < 8s.
        write_config(
            &cfg_path,
            r#"
[server]
tcp_enabled = false
unix_socket = true

[[worker]]
name = "stubborn"
command = "trap '' TERM; sleep 60"
grace = 30
"#,
        );
        d.reload().await.expect("reload stubborn worker");
        tokio::time::sleep(Duration::from_millis(250)).await;

        let stop_start = Instant::now();
        cancel.cancel();
        let res = tokio::time::timeout(Duration::from_secs(8), done)
            .await
            .expect("minimal shutdown must finish inside 8s container grace window")
            .expect("join daemon");
        assert!(res.is_ok(), "clean minimal shutdown failed: {res:?}");
        assert!(
            stop_start.elapsed() < Duration::from_secs(7),
            "minimal shutdown took {:?} (>= 7s)",
            stop_start.elapsed()
        );
    }
}
