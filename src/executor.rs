//! Process executor, durable execution queue, bounded retry scheduler, and
//! deferred run-history finalizer.
//!
//! Ported from Go's `internal/executor/` (`executor.go`, `accounting.go`,
//! `exitwatch_linux.go`, `finalizer.go`, `monitor.go`, `persistlag.go`,
//! `queue.go`, `retries.go`, `storage.go`).
//!
//! Architecture invariants:
//! - Zero per-child OS threads and zero polling: child stdout/stderr pipes use
//!   `pipe2(O_CLOEXEC)` + `O_NONBLOCK` + a single combined `RunLogTask::pump`
//!   with stack-allocated `MaybeUninit` read buffers and coalesced
//!   non-blocking `read(2)` calls; child exit uses Linux `pidfd_open(PIDFD_NONBLOCK)`
//!   + `AsyncFd` + direct `wait4(WNOHANG, rusage)` reaping inline in `execute_run`.
//! - Hot metadata writes (`create_run`, `start_run`, `finish_run`) route through
//!   `Store`'s lazy `"minicrond-meta-writer"` async actor with timeouts; cold
//!   blocking calls stay in `spawn_blocking`, and all log file I/O of a run
//!   stays in its `RunLogTask` on the log threads (ADR-27). Every wait for them
//!   is bounded, so a stalled disk/DB never stalls Tokio's reactor.
//! - Background tasks (`finalize_loop`, `queue_loop`, `retry_loop`) start lazily
//!   only when first needed (zero idle tasks/threads/wakeups).
//! - Execution first (ADR-16), `on_history_unavailable = "skip"` (ADR-19),
//!   deferred history sync (ADR-23), queue liveness & quiet edits (ADR-25).

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::io::unix::AsyncFd;
use tokio::io::Interest;
use tokio::sync::{mpsc, oneshot, watch, Notify, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::fault;
use crate::logio::Waited;
use crate::logstore::{self, Store as LogStore, Writer, WriterOptions};
use crate::model::{self, Definition, ResourceUsage, Run};
use crate::procstats;
use crate::store::{Idempotency, QueueItem, QueueLimits, Store, StoreError};
use crate::trustedpath;
use crate::{log_error, log_info, log_warn};

// ============================================================================
// Constants
// ============================================================================

/// Bounds startup-run outcomes nobody has taken yet. Each live worker leaves at
/// most one.
const MAX_OUTCOMES: usize = 1024;

/// Bounds the synchronous insert of a run row on the execution path (ADR-16,
/// ADR-25). A stalled or locked database must not delay a launch or hold the
/// admission lock by more than this.
const CREATE_RUN_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds the running-state write that follows a spawn.
const START_PERSIST_TIMEOUT: Duration = Duration::from_secs(3);

/// Bounds sealing a run's log so a slow log disk never stalls run completion
/// (ADR-16).
const SEAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounds how long shutdown waits for runs to finish cleanup after its deadline
/// has forced them to stop.
const FORCED_RUN_JOIN: Duration = Duration::from_secs(3);

/// Bounds post-exit pipe draining when descendants keep stdout/stderr open.
const POST_EXIT_PIPE_DRAIN: Duration = Duration::from_secs(5);

/// Finalizer retry backoff bounds and fail-streak circuit breaker.
const FINALIZER_BACKOFF_MIN: Duration = Duration::from_secs(1);
const FINALIZER_BACKOFF_MAX: Duration = Duration::from_secs(30);
const FINALIZER_FAIL_STREAK: usize = 3;
const HISTORY_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Queue drain constants.
const QUEUE_EXPIRE_BATCH: usize = 100;
const QUEUE_HEAD_WINDOW: usize = 64;
const QUEUE_BACKOFF_MIN: Duration = Duration::from_secs(1);
const QUEUE_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Pending retry evidence ring & batch size.
const RETRY_EVIDENCE_CAP: usize = 64;
const RETRY_BATCH: usize = 16;

/// Maximum size for `env_file` and `file:` secrets (1 MiB).
const MAX_ENV_FILE_BYTES: u64 = 1 << 20;

/// Maximum pipe chunks read in one readiness turn before yielding back to Tokio,
/// preventing a saturated pipe from starving timeouts or stop signals.
const MAX_PIPE_CHUNKS_PER_TURN: usize = 4;

/// Reads per pipe when it is closed before EOF: what a full pipe holds and then
/// some, but not without end for a descendant that keeps writing.
const CLOSE_DRAIN_CHUNKS: usize = 16;

// ============================================================================
// Errors & Options
// ============================================================================

/// Errors returned by [`Service`] operations.
#[derive(Debug, thiserror::Error)]
pub enum ExecutorError {
    #[error("daemon shutdown")]
    Shutdown,
    #[error("definition is disabled")]
    Disabled,
    #[error("execution queue is full")]
    QueueFull,
    #[error("execution queue is unavailable")]
    QueueUnavailable,
    #[error("idempotency key reused with different request")]
    IdempotencyConflict,
    #[error("not found")]
    NotFound,
    #[error("concurrent run capacity is full")]
    Capacity,
    #[error(transparent)]
    Store(StoreError),
    #[error("{0}")]
    Other(String),
}

impl From<StoreError> for ExecutorError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::IdempotencyConflict => ExecutorError::IdempotencyConflict,
            other => ExecutorError::Store(other),
        }
    }
}

/// Bounds the durable execution queue, the pending-retry budget, and the
/// background finalizer budget (ADR-9). Zero values select defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueOptions {
    /// Restores pre-queue behavior: over-capacity triggers are recorded
    /// `skipped/queue_full`.
    pub disabled: bool,
    pub max_items: i64,
    pub max_per_job: i64,
    pub max_bytes: i64,
    pub max_age: Duration,
    /// Maximum queued runs started per second while a startup backlog is
    /// draining (ADR-25). Live queued runs are not paced.
    pub drain_rate: i64,
    /// Caps retries waiting for their delay.
    pub max_pending_retries: usize,
    /// Caps runs whose history waits for the background writer (ADR-16).
    pub max_finalizers: usize,
}

impl QueueOptions {
    pub fn with_defaults(mut self) -> Self {
        if self.max_items <= 0 {
            self.max_items = 100;
        }
        if self.max_per_job <= 0 {
            self.max_per_job = 25.min(self.max_items);
        }
        if self.max_bytes <= 0 {
            self.max_bytes = 256 << 10;
        }
        if self.max_age.is_zero() {
            self.max_age = Duration::from_secs(900);
        }
        if self.drain_rate <= 0 {
            self.drain_rate = 5;
        }
        if self.max_pending_retries == 0 {
            self.max_pending_retries = 500;
        }
        if self.max_finalizers == 0 {
            self.max_finalizers = 1024;
        }
        self
    }
}

// ============================================================================
// Public Diagnostics & Monitor Types
// ============================================================================

/// Identifies a run's direct child process (not its descendants).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessTarget {
    pub run_id: String,
    pub job: String,
    pub kind: String,
    pub pid: i32,
    #[serde(rename = "process_start_id")]
    pub start_id: String,
}

/// Terminal-state persistence lag statistics since daemon start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistenceLag {
    pub persisted: i64,
    pub last_ms: i64,
    pub max_ms: i64,
    pub total_ms: i64,
    pub pending: i64,
    pub pending_oldest_age_ms: i64,
}

/// Execution queue diagnostics for `GET /api/v1/daemon`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueDiagnostics {
    pub enabled: bool,
    pub depth: usize,
    pub bytes: i64,
    pub oldest_age_s: f64,
    pub max_items: i64,
    pub max_per_job: i64,
    pub max_bytes: i64,
    pub max_age_s: f64,
    pub drain_rate: i64,
    pub expired: i64,
    pub rejected: i64,
    pub unavailable: i64,
    pub dropped: i64,
}

/// Pending retry budget diagnostics (`diagnostics.pending_retries`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryStats {
    pub count: usize,
    pub max: usize,
    pub dropped: i64,
}

/// Finalizer budget diagnostics (`diagnostics.finalizers`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalizerStats {
    pub background: usize,
    pub inline: usize,
    pub max: usize,
}

/// Run-history degradation diagnostics (`diagnostics.run_history`, ADR-16).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunHistoryDiagnostics {
    pub storage_degraded: bool,
    pub read_only: bool,
    pub deferred: i64,
    pub dropped: i64,
    pub pending: usize,
}

/// Combined pending-work diagnostics report matching Go's `executor.Diagnostics`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Diagnostics {
    pub execution_queue: QueueDiagnostics,
    pub pending_retries: usize,
    pub max_pending_retries: usize,
    pub retries_dropped: i64,
    pub finalizers: usize,
    pub inline_finalizers: usize,
    pub max_finalizers: usize,
    pub storage_degraded: bool,
    pub history_deferred: i64,
    pub history_dropped: i64,
}

// ============================================================================
// Internal State Types
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopCause {
    Stopped,
    Shutdown,
}

struct ActiveRun {
    run_id: String,
    def: Arc<Definition>,
    stop_tx: watch::Sender<Option<StopCause>>,
    force: CancellationToken,
    /// Set to `true` before notifying any lazily-created `done_tx` waiter.
    done: AtomicBool,
    /// Lazily initialized only when `wait()` or `shutdown()` subscribes, so
    /// 99.999% of unattended runs allocate no `watch::channel` and perform no
    /// `notify_waiters()` on completion.
    done_tx: Mutex<Option<watch::Sender<bool>>>,
    pgid: AtomicI32,
    /// Set once the direct child process has been reaped (or handed to a
    /// blocking fallback reaper) so panic cleanup never double-reaps or leaves
    /// a zombie.
    reaped: AtomicBool,
    monitor: Mutex<(i32, String)>,
    unrecorded: bool,
}

impl ActiveRun {
    fn new(run_id: String, def: Arc<Definition>, unrecorded: bool) -> Arc<Self> {
        let (stop_tx, _) = watch::channel(None);
        Arc::new(Self {
            run_id,
            def,
            stop_tx,
            force: CancellationToken::new(),
            done: AtomicBool::new(false),
            done_tx: Mutex::new(None),
            pgid: AtomicI32::new(0),
            reaped: AtomicBool::new(false),
            monitor: Mutex::new((0, String::new())),
            unrecorded,
        })
    }

    fn cancel(&self, cause: StopCause) {
        self.stop_tx.send_if_modified(|cur| {
            if cur.is_none() {
                *cur = Some(cause);
                true
            } else {
                false
            }
        });
    }

    #[inline]
    fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    fn subscribe_done(&self) -> watch::Receiver<bool> {
        let mut guard = self.done_tx.lock();
        let tx = guard.get_or_insert_with(|| {
            let (tx, _) = watch::channel(self.done.load(Ordering::Acquire));
            tx
        });
        tx.subscribe()
    }

    fn mark_done(&self) {
        // Store `done = true` before locking `done_tx`: any concurrent
        // `subscribe_done()` acquiring `done_tx` after us observes `true`, and
        // any caller that acquired `done_tx` before us installed `Some(tx)`
        // which we notify here.
        self.done.store(true, Ordering::Release);
        let guard = self.done_tx.lock();
        if let Some(tx) = guard.as_ref() {
            tx.send_replace(true);
        }
    }
}

#[derive(Clone, Debug)]
struct StartInfo {
    pid: i32,
    pgid: i32,
    id: String,
    at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
struct Terminal {
    status: String,
    reason: String,
    code: Option<i32>,
    signal: String,
    ended: DateTime<Utc>,
    ended_mono: Instant,
    bytes: i64,
    truncated: bool,
    retry: bool,
    usage: Option<ResourceUsage>,
}

struct FinalItem {
    generation: u64,
    r: Run,
    d: Arc<Definition>,
    create: bool,
    start: bool,
    started: Option<StartInfo>,
    done: bool,
    t: Option<Terminal>,
    token: u64,
    backoff: Duration,
    next_try: Instant,
    attempts: usize,
}

struct FinalItemView {
    generation: u64,
    r: Run,
    synced: bool,
    create: bool,
    start: bool,
    started: Option<StartInfo>,
    done: bool,
    t: Option<Terminal>,
}

struct PersistLagState {
    count: AtomicI64,
    total_ns: AtomicI64,
    last_ns: AtomicI64,
    max_ns: AtomicI64,
    pending: Mutex<PersistLagPending>,
}

struct PersistLagPending {
    next: u64,
    entries: HashMap<u64, Instant>,
}

impl PersistLagState {
    fn new() -> Self {
        Self {
            count: AtomicI64::new(0),
            total_ns: AtomicI64::new(0),
            last_ns: AtomicI64::new(0),
            max_ns: AtomicI64::new(0),
            pending: Mutex::new(PersistLagPending {
                next: 0,
                entries: HashMap::new(),
            }),
        }
    }

    fn observe(&self, ended_mono: Instant) {
        let d_ns = ended_mono.elapsed().as_nanos().min(i64::MAX as u128) as i64;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_ns.fetch_add(d_ns, Ordering::Relaxed);
        self.last_ns.store(d_ns, Ordering::Relaxed);
        let mut old = self.max_ns.load(Ordering::Relaxed);
        while d_ns > old {
            match self.max_ns.compare_exchange_weak(
                old,
                d_ns,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(cur) => old = cur,
            }
        }
    }

    fn start_pending(&self, ended_mono: Instant) -> u64 {
        let mut p = self.pending.lock();
        p.next += 1;
        let token = p.next;
        p.entries.insert(token, ended_mono);
        token
    }

    fn end_pending(&self, token: u64) {
        let mut p = self.pending.lock();
        p.entries.remove(&token);
    }

    fn snapshot(&self) -> PersistenceLag {
        let mut l = PersistenceLag {
            persisted: self.count.load(Ordering::Relaxed),
            last_ms: self.last_ns.load(Ordering::Relaxed) / 1_000_000,
            max_ms: self.max_ns.load(Ordering::Relaxed) / 1_000_000,
            total_ms: self.total_ns.load(Ordering::Relaxed) / 1_000_000,
            pending: 0,
            pending_oldest_age_ms: 0,
        };
        let p = self.pending.lock();
        l.pending = p.entries.len() as i64;
        if let Some(oldest) = p.entries.values().min().copied() {
            l.pending_oldest_age_ms = oldest.elapsed().as_millis().min(i64::MAX as u128) as i64;
        }
        l
    }
}

struct StorageHealth {
    down: AtomicBool,
    since_ns: AtomicI64,
    deferred: AtomicI64,
    dropped: AtomicI64,
}

impl StorageHealth {
    fn new() -> Self {
        Self {
            down: AtomicBool::new(false),
            since_ns: AtomicI64::new(0),
            deferred: AtomicI64::new(0),
            dropped: AtomicI64::new(0),
        }
    }
}

struct QueueState {
    depth: AtomicI64,
    backlog: AtomicI64,
    wake: Notify,
    expired: AtomicI64,
    rejected: AtomicI64,
    unavailable: AtomicI64,
    dropped: AtomicI64,
}

impl QueueState {
    fn new() -> Self {
        Self {
            depth: AtomicI64::new(0),
            backlog: AtomicI64::new(0),
            wake: Notify::new(),
            expired: AtomicI64::new(0),
            rejected: AtomicI64::new(0),
            unavailable: AtomicI64::new(0),
            dropped: AtomicI64::new(0),
        }
    }

    /// Records that `n` items left the queue (started, dropped, or expired).
    fn left(&self, n: i64) {
        self.depth.fetch_sub(n, Ordering::AcqRel);
        if self.backlog.load(Ordering::Acquire) > 0
            && self.backlog.fetch_sub(n, Ordering::AcqRel) - n < 0
        {
            self.backlog.store(0, Ordering::Release);
        }
    }
}

#[derive(Clone, Debug)]
struct RetryItem {
    due: Instant,
    seq: u64,
    run_id: String,
    name: String,
    def_id: i64,
    revision: i64,
    hash: String,
    attempt: i64,
    scheduled: Option<DateTime<Utc>>,
    delay: Duration,
}

impl PartialEq for RetryItem {
    fn eq(&self, other: &Self) -> bool {
        self.due == other.due && self.seq == other.seq
    }
}
impl Eq for RetryItem {}

impl PartialOrd for RetryItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RetryItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.due.cmp(&other.due).then_with(|| self.seq.cmp(&other.seq))
    }
}

struct RetryInner {
    next_seq: u64,
    heap: BinaryHeap<Reverse<RetryItem>>,
    evidence: VecDeque<RetryItem>,
}

struct RetryState {
    mu: Mutex<RetryInner>,
    wake: Notify,
    dropped: AtomicI64,
    lost: AtomicI64,
}

impl RetryState {
    fn new() -> Self {
        Self {
            mu: Mutex::new(RetryInner {
                next_seq: 0,
                heap: BinaryHeap::new(),
                evidence: VecDeque::new(),
            }),
            wake: Notify::new(),
            dropped: AtomicI64::new(0),
            lost: AtomicI64::new(0),
        }
    }
}

type OnFinishedCb = Arc<dyn Fn(&Run, &Definition) + Send + Sync>;
type OnRunStoredCb = Arc<dyn Fn(String) + Send + Sync>;

#[cfg(test)]
type FinishHook = Arc<dyn Fn(&str) -> Result<(), StoreError> + Send + Sync>;
#[cfg(test)]
type SystemLogHook = Arc<dyn Fn(&Writer, &str, &str) + Send + Sync>;
#[cfg(test)]
type CurrentUserHook = Arc<dyn Fn() -> Result<PasswdEntry, String> + Send + Sync>;

struct CoreState {
    closing: bool,
    active: HashMap<String, Arc<ActiveRun>>,
    by_job: HashMap<String, usize>,
    finalizing: HashMap<String, FinalItem>,
    next_final_gen: u64,
    outcomes: HashMap<String, Run>,
    in_flight_admissions: usize,
    bg_tasks: usize,
    finals_started: bool,
    queue_started: bool,
    retries_started: bool,
    on_finished: Option<OnFinishedCb>,
    on_run_stored: Option<OnRunStoredCb>,
}

// ============================================================================
// Service
// ============================================================================

/// Execution service managing child processes, concurrency limits, the durable
/// execution queue, pending retries, and deferred run-history finalization.
pub struct Service {
    self_weak: Weak<Self>,
    store: Arc<Store>,
    logs: Arc<LogStore>,
    boot_id: String,
    capacity: Semaphore,
    max_line: usize,
    trusted_path: Option<Vec<String>>,
    /// Cached daemon effective UID, `(home_dir, username)`, startup system log
    /// message, default clean `PATH`, and `/dev/null` descriptor so default-user
    /// spawns avoid per-run `geteuid`/`getpwuid_r`/`open("/dev/null")` syscalls
    /// and string allocations.
    euid: u32,
    default_identity: (String, String),
    default_start_msg: String,
    default_path: String,
    dev_null: Option<OwnedFd>,
    /// Optional snapshot of the filtered inherited process environment
    /// `(key, value, is_home_user_logname)` populated once under
    /// `Profile::Minimal` so `env_base = "inherit"` spawns borrow keys/values
    /// without re-scanning `std::env::vars_os()`.
    inherited_env: Option<Vec<(OsString, OsString, bool)>>,
    /// Shutdown grace cap in nanoseconds (`0` = no cap).
    shutdown_grace_ns: AtomicI64,
    /// Serializes overlap/capacity decisions between triggers and queue drains.
    admission: Semaphore,
    /// Cancelled by `begin_shutdown` to release waiting admissions and loops.
    stopping: CancellationToken,
    mu: Mutex<CoreState>,
    admissions_zero: Notify,
    bg_done_tx: watch::Sender<bool>,
    finals_wake: Notify,
    queue_opt: QueueOptions,
    queue: QueueState,
    retries: RetryState,
    persist_lag: PersistLagState,
    health: StorageHealth,

    #[cfg(test)]
    finish_hook: Mutex<Option<FinishHook>>,
    #[cfg(test)]
    system_log_hook: Mutex<Option<SystemLogHook>>,
    #[cfg(test)]
    current_user_hook: Mutex<Option<CurrentUserHook>>,
}

/// RAII guard for an in-flight admission registered with shutdown.
struct AdmissionGuard {
    svc: Arc<Service>,
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        let mut st = self.svc.mu.lock();
        st.in_flight_admissions -= 1;
        let notify = st.closing && st.in_flight_admissions == 0;
        drop(st);
        if notify {
            self.svc.admissions_zero.notify_waiters();
        }
    }
}

/// RAII guard for an acquired concurrency capacity slot.
struct SlotGuard {
    svc: Arc<Service>,
    armed: bool,
    /// Wake the queue loop when the slot is given back.
    wake: bool,
}

impl SlotGuard {
    fn new(svc: Arc<Service>) -> Self {
        Self {
            svc,
            armed: true,
            wake: true,
        }
    }

    /// Guard for a slot taken by the queue loop itself. Giving it back must not
    /// wake the loop: that would end its own backoff at once and spin while the
    /// database keeps failing.
    fn for_drain(svc: Arc<Service>) -> Self {
        Self {
            svc,
            armed: true,
            wake: false,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if self.wake {
            self.svc.release_slot();
        } else {
            self.svc.capacity.add_permits(1);
        }
    }
}

/// RAII guard for a background loop task counted in `bg_tasks`.
struct BgTaskGuard {
    svc: Arc<Service>,
}

impl Drop for BgTaskGuard {
    fn drop(&mut self) {
        let mut st = self.svc.mu.lock();
        st.bg_tasks -= 1;
        let done = st.closing && st.bg_tasks == 0;
        drop(st);
        if done {
            self.svc.bg_done_tx.send_replace(true);
        }
    }
}

/// RAII guard guaranteeing `active`, `by_job`, capacity slot, and completion
/// notification are always released when a run task exits (even on panic).
struct ActiveCleanupGuard {
    svc: Arc<Service>,
    is_job: bool,
    active: Arc<ActiveRun>,
}

impl Drop for ActiveCleanupGuard {
    fn drop(&mut self) {
        {
            let mut st = self.svc.mu.lock();
            st.active.remove(&self.active.run_id);
            if let Some(cnt) = st.by_job.get_mut(&self.active.def.name) {
                if *cnt <= 1 {
                    st.by_job.remove(&self.active.def.name);
                } else {
                    *cnt -= 1;
                }
            }
        }
        if self.is_job {
            self.svc.release_slot();
        }
        self.active.mark_done();
    }
}

/// Zero-allocation future wrapper that isolates unwinding panics inside async
/// functions (Tokio equivalent of `fault.Call`).
struct CatchUnwindFuture<F>(AssertUnwindSafe<F>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is structurally pinned to its inner future `F`. If
        // `F::poll` unwinds, we immediately return `Poll::Ready(Err(_))` so `F`
        // is never polled again.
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
                Poll::Ready(Err(msg))
            }
        }
    }
}

impl Service {
    /// Creates a new execution service using [`crate::profile::Profile::Default`].
    pub fn new(
        store: Arc<Store>,
        logs: Arc<LogStore>,
        max_concurrent: usize,
        max_line: usize,
        trusted_path: Option<Vec<String>>,
        queue_opt: QueueOptions,
    ) -> Arc<Self> {
        Self::new_with_profile(
            store,
            logs,
            max_concurrent,
            max_line,
            trusted_path,
            queue_opt,
            crate::profile::Profile::Default,
        )
    }

    /// Creates a new execution service configured for `profile`.
    pub fn new_with_profile(
        store: Arc<Store>,
        logs: Arc<LogStore>,
        max_concurrent: usize,
        max_line: usize,
        trusted_path: Option<Vec<String>>,
        queue_opt: QueueOptions,
        profile: crate::profile::Profile,
    ) -> Arc<Self> {
        let max_concurrent = if max_concurrent == 0 {
            profile.default_max_concurrent_runs().max(1) as usize
        } else {
            max_concurrent
        };
        let max_line = if max_line == 0 { 256 << 10 } else { max_line };
        let boot_id = {
            let id = kernel_boot_id();
            if id.is_empty() {
                uuid::Uuid::now_v7().to_string()
            } else {
                id
            }
        };
        let euid = unsafe { libc::geteuid() };
        let default_identity = match lookup_passwd_by_uid(euid) {
            Ok(pw) => (pw.home_dir, pw.username),
            Err(_) => (String::new(), euid.to_string()),
        };
        let default_start_msg = format!("process started as {}", default_identity.1);
        let default_path = trusted_path
            .as_deref()
            .map(|tp| tp.join(":"))
            .unwrap_or_else(|| "/usr/bin:/bin".to_string());
        let dev_null = open_dev_null();
        let inherited_env = profile
            .cache_inherited_env()
            .then(snapshot_inherited_env);
        let (bg_done_tx, _) = watch::channel(false);
        Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            store,
            logs,
            boot_id,
            capacity: Semaphore::new(max_concurrent),
            max_line,
            trusted_path,
            euid,
            default_identity,
            default_start_msg,
            default_path,
            dev_null,
            inherited_env,
            shutdown_grace_ns: AtomicI64::new(0),
            admission: Semaphore::new(1),
            stopping: CancellationToken::new(),
            mu: Mutex::new(CoreState {
                closing: false,
                active: HashMap::new(),
                by_job: HashMap::new(),
                finalizing: HashMap::new(),
                next_final_gen: 0,
                outcomes: HashMap::new(),
                in_flight_admissions: 0,
                bg_tasks: 0,
                finals_started: false,
                queue_started: false,
                retries_started: false,
                on_finished: None,
                on_run_stored: None,
            }),
            admissions_zero: Notify::new(),
            bg_done_tx,
            finals_wake: Notify::new(),
            queue_opt: queue_opt.with_defaults(),
            queue: QueueState::new(),
            retries: RetryState::new(),
            persist_lag: PersistLagState::new(),
            health: StorageHealth::new(),
            #[cfg(test)]
            finish_hook: Mutex::new(None),
            #[cfg(test)]
            system_log_hook: Mutex::new(None),
            #[cfg(test)]
            current_user_hook: Mutex::new(None),
        })
    }

    fn arc_self(&self) -> Arc<Self> {
        self.self_weak
            .upgrade()
            .expect("Service Arc dropped while executing method")
    }

    /// Sets the callback invoked after a run completes (whether or not terminal
    /// persistence succeeded inline).
    #[allow(clippy::type_complexity)]
    pub fn set_on_finished(&self, cb: Arc<dyn Fn(&Run, &Definition) + Send + Sync>) {
        self.mu.lock().on_finished = Some(cb);
    }

    /// Sets the callback invoked by the background history writer after storing
    /// the row of a run admitted without one (ADR-16).
    pub fn set_on_run_stored(&self, cb: Arc<dyn Fn(String) + Send + Sync>) {
        self.mu.lock().on_run_stored = Some(cb);
    }

    /// Caps each run's stop grace during daemon shutdown (`scheduler.shutdown_grace`).
    /// Zero removes the cap.
    pub fn set_shutdown_grace(&self, grace: Duration) {
        let ns = grace.as_nanos().min(i64::MAX as u128) as i64;
        self.shutdown_grace_ns.store(ns, Ordering::Relaxed);
    }

    fn shutdown_grace_for(&self, grace_secs: i64) -> i64 {
        let limit_ns = self.shutdown_grace_ns.load(Ordering::Relaxed);
        if limit_ns <= 0 {
            return grace_secs;
        }
        let grace_ns = grace_secs.saturating_mul(1_000_000_000);
        if grace_ns <= limit_ns {
            return grace_secs;
        }
        (limit_ns / 1_000_000_000).max(1)
    }

    /// Returns the number of currently active runs for `job`.
    pub fn active_count(&self, job: &str) -> usize {
        self.mu.lock().by_job.get(job).copied().unwrap_or(0)
    }

    /// Reports whether a background finalizer is still trying to persist
    /// deferred history for `run_id`.
    pub fn finalizing(&self, run_id: &str) -> bool {
        self.mu.lock().finalizing.contains_key(run_id)
    }

    /// Reports whether `run_id` was admitted without a stored row and the
    /// background history writer has not stored it yet (ADR-16).
    pub fn run_history_pending(&self, run_id: &str) -> bool {
        self.mu
            .lock()
            .finalizing
            .get(run_id)
            .is_some_and(|it| it.create)
    }

    /// Reports whether execution-path metadata writes are currently failing.
    pub fn storage_degraded(&self) -> bool {
        self.health.down.load(Ordering::Acquire)
    }

    /// Reports `(deferred, dropped)` run history counters (process lifetime).
    pub fn history_counts(&self) -> (i64, i64) {
        (
            self.health.deferred.load(Ordering::Relaxed),
            self.health.dropped.load(Ordering::Relaxed),
        )
    }

    /// Reports `(background, inline)` finalizer counts. `inline` is always 0.
    pub fn finalizers(&self) -> (usize, usize) {
        (self.mu.lock().finalizing.len(), 0)
    }

    /// Reports the number of retries currently waiting for their delay.
    pub fn pending_retries(&self) -> usize {
        self.retries.mu.lock().heap.len()
    }

    /// Reports retries dropped at `max_pending_retries` since daemon start.
    pub fn retries_dropped(&self) -> i64 {
        self.retries.dropped.load(Ordering::Relaxed)
    }

    /// Returns a watch receiver that resolves to `true` (or closes) once `run_id`
    /// has finished cleanup, log sealing, and terminal-state persistence attempt.
    /// Returns `None` for unknown or already-finished runs.
    pub fn wait(&self, run_id: &str) -> Option<watch::Receiver<bool>> {
        let active = self.mu.lock().active.get(run_id).cloned()?;
        Some(active.subscribe_done())
    }

    /// Convenience helper awaiting completion of `run_id` if currently active.
    pub async fn wait_run(&self, run_id: &str) {
        if let Some(mut rx) = self.wait(run_id) {
            let _ = rx.wait_for(|&done| done).await;
        }
    }

    /// Returns once the in-memory outcome of a finished startup run (a worker
    /// lifetime or `[[init]]` task), available as soon as `wait()` completes
    /// whether or not the database stored it (ADR-16).
    pub fn take_outcome(&self, run_id: &str) -> Option<Run> {
        self.mu.lock().outcomes.remove(run_id)
    }

    /// Copies at most `limit` active process targets under the short state lock,
    /// returning `(targets, total_active)`. Procfs I/O happens outside the lock.
    pub fn monitor_targets(&self, limit: usize) -> (Vec<ProcessTarget>, usize) {
        let st = self.mu.lock();
        let total = st.active.len();
        let cap = limit.min(total);
        let mut targets = Vec::with_capacity(cap);
        for a in st.active.values() {
            if targets.len() >= limit {
                break;
            }
            let (pid, start_id) = {
                let mon = a.monitor.lock();
                (mon.0, mon.1.clone())
            };
            targets.push(ProcessTarget {
                run_id: a.run_id.clone(),
                job: a.def.name.clone(),
                kind: a.def.kind.clone(),
                pid,
                start_id,
            });
        }
        (targets, total)
    }

    /// Returns terminal-state persistence lag statistics.
    pub fn persistence_lag(&self) -> PersistenceLag {
        self.persist_lag.snapshot()
    }

    /// Computes execution queue diagnostics on demand from the read pool.
    pub fn queue_diagnostics(&self) -> QueueDiagnostics {
        let o = self.queue_opt;
        let mut q = QueueDiagnostics {
            enabled: !o.disabled,
            depth: self.queue.depth.load(Ordering::Relaxed).max(0) as usize,
            bytes: 0,
            oldest_age_s: 0.0,
            max_items: o.max_items,
            max_per_job: o.max_per_job,
            max_bytes: o.max_bytes,
            max_age_s: o.max_age.as_secs_f64(),
            drain_rate: o.drain_rate,
            expired: self.queue.expired.load(Ordering::Relaxed),
            rejected: self.queue.rejected.load(Ordering::Relaxed),
            unavailable: self.queue.unavailable.load(Ordering::Relaxed),
            dropped: self.queue.dropped.load(Ordering::Relaxed),
        };
        if !o.disabled || q.depth > 0 {
            if let Ok(st) = self.store.queue_stats_read() {
                q.depth = st.depth;
                q.bytes = st.bytes;
                if st.oldest_us > 0 {
                    let now_us = Utc::now().timestamp_micros();
                    let age_us = now_us.saturating_sub(st.oldest_us).max(0);
                    q.oldest_age_s = age_us as f64 / 1_000_000.0;
                }
            }
        }
        q
    }

    /// Returns pending retry budget statistics.
    pub fn retry_stats(&self) -> RetryStats {
        RetryStats {
            count: self.pending_retries(),
            max: self.queue_opt.max_pending_retries,
            dropped: self.retries_dropped(),
        }
    }

    /// Returns background finalizer statistics.
    pub fn finalizer_stats(&self) -> FinalizerStats {
        let (background, inline) = self.finalizers();
        FinalizerStats {
            background,
            inline,
            max: self.queue_opt.max_finalizers,
        }
    }

    /// Returns run-history degradation statistics (ADR-16).
    pub fn run_history_diagnostics(&self) -> RunHistoryDiagnostics {
        let (deferred, dropped) = self.history_counts();
        let (pending, _) = self.finalizers();
        let read_only = self.store.read_only();
        RunHistoryDiagnostics {
            storage_degraded: self.storage_degraded() || read_only,
            read_only,
            deferred,
            dropped,
            pending,
        }
    }

    /// Returns the combined pending-work diagnostics report.
    pub fn diagnostics(&self) -> Diagnostics {
        let q = self.queue_diagnostics();
        let (background, inline) = self.finalizers();
        let (deferred, dropped) = self.history_counts();
        Diagnostics {
            execution_queue: q,
            pending_retries: self.pending_retries(),
            max_pending_retries: self.queue_opt.max_pending_retries,
            retries_dropped: self.retries_dropped(),
            finalizers: background,
            inline_finalizers: inline,
            max_finalizers: self.queue_opt.max_finalizers,
            storage_degraded: self.storage_degraded(),
            history_deferred: deferred,
            history_dropped: dropped,
        }
    }

    fn is_closing(&self) -> bool {
        self.mu.lock().closing
    }

    fn history_pending(&self) -> bool {
        !self.mu.lock().finalizing.is_empty()
    }

    fn begin_admission(&self) -> Option<AdmissionGuard> {
        let mut st = self.mu.lock();
        if st.closing {
            return None;
        }
        st.in_flight_admissions += 1;
        drop(st);
        Some(AdmissionGuard {
            svc: self.arc_self(),
        })
    }

    async fn acquire_admission(
        &self,
    ) -> Result<tokio::sync::SemaphorePermit<'_>, ExecutorError> {
        if let Ok(permit) = self.admission.try_acquire() {
            return Ok(permit);
        }
        tokio::select! {
            res = self.admission.acquire() => res.map_err(|_| ExecutorError::Shutdown),
            _ = self.stopping.cancelled() => Err(ExecutorError::Shutdown),
        }
    }

    fn release_slot(&self) {
        self.capacity.add_permits(1);
        if self.queue.depth.load(Ordering::Acquire) > 0 {
            self.queue.wake.notify_one();
        }
    }

    fn queueable(&self, trigger: &str) -> bool {
        if self.queue_opt.disabled {
            return false;
        }
        matches!(trigger, "schedule" | "manual" | "retry")
    }

    fn queue_limits(&self) -> QueueLimits {
        let o = self.queue_opt;
        QueueLimits {
            max_items: o.max_items.max(0) as usize,
            max_per_job: o.max_per_job.max(0) as usize,
            max_bytes: o.max_bytes,
            max_age: o.max_age,
        }
    }

    fn storage_failed(&self, err: &str) {
        if self
            .health
            .down
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.health
                .since_ns
                .store(Utc::now().timestamp_nanos_opt().unwrap_or(0), Ordering::Relaxed);
            log_error!(
                "metadata storage is failing; runs keep executing and their history is written when storage recovers",
                "error" => err
            );
        }
    }

    fn storage_recovered(&self) {
        if self
            .health
            .down
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let since = self.health.since_ns.load(Ordering::Relaxed);
            let now = Utc::now().timestamp_nanos_opt().unwrap_or(0);
            let secs = (now.saturating_sub(since)).max(0) / 1_000_000_000;
            log_warn!(
                "metadata storage recovered; writing deferred run history",
                "degraded_for" => format!("{secs}s")
            );
        }
    }

    fn history_lost(&self, r: &Run, what: &str) {
        let n = self.health.dropped.fetch_add(1, Ordering::Relaxed) + 1;
        log_error!(
            "run history not recorded: metadata storage is failing and the deferred-history budget is full; execution continues",
            "run" => &r.id,
            "job" => &r.job,
            "missing" => what,
            "limit" => self.queue_opt.max_finalizers,
            "dropped_total" => n
        );
    }

    fn start_bg_loop<F, Fut>(&self, which: BgLoop, spawn_fn: F) -> bool
    where
        F: FnOnce(Arc<Service>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut st = self.mu.lock();
        if st.closing {
            return false;
        }
        let flag = match which {
            BgLoop::Finalizer => &mut st.finals_started,
            BgLoop::Queue => &mut st.queue_started,
            BgLoop::Retry => &mut st.retries_started,
        };
        if !*flag {
            *flag = true;
            st.bg_tasks += 1;
            drop(st);
            let svc = self.arc_self();
            let guard = BgTaskGuard {
                svc: Arc::clone(&svc),
            };
            let fut = spawn_fn(svc);
            tokio::spawn(async move {
                let _guard = guard;
                fut.await;
            });
        }
        true
    }

    // ========================================================================
    // Trigger / Admission / RecordMissed
    // ========================================================================

    /// Triggers a job or worker run.
    pub async fn trigger(
        &self,
        d: Definition,
        def_hash: String,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
    ) -> Result<Run, ExecutorError> {
        let (r, _) = self
            .trigger_inner_opt(
                Arc::new(d),
                HashInput::Owned(def_hash),
                trigger,
                scheduled,
                None,
                1,
                String::new(),
                true,
            )
            .await?;
        Ok(r.expect("trigger_inner_opt(return_run=true) must return Run"))
    }

    /// Triggers a job or worker run with optional idempotency key, returning
    /// `(run, replayed)`.
    pub async fn trigger_idempotent(
        &self,
        d: Definition,
        def_hash: String,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
        idem: Option<Idempotency>,
    ) -> Result<(Run, bool), ExecutorError> {
        let (r, replayed) = self
            .trigger_inner_opt(
                Arc::new(d),
                HashInput::Owned(def_hash),
                trigger,
                scheduled,
                idem,
                1,
                String::new(),
                true,
            )
            .await?;
        Ok((
            r.expect("trigger_inner_opt(return_run=true) must return Run"),
            replayed,
        ))
    }

    /// Zero-clone scheduled trigger hot path used by [`crate::scheduler::Scheduler`]:
    /// shares `Arc<Definition>` and `Arc<str>` hash and skips constructing a
    /// discarded `Run` return copy.
    pub(crate) async fn trigger_scheduled(
        &self,
        d: Arc<Definition>,
        hash: Arc<str>,
        scheduled: DateTime<Utc>,
    ) -> Result<(), ExecutorError> {
        self.trigger_inner_opt(
            d,
            HashInput::Arc(hash),
            "schedule",
            Some(scheduled),
            None,
            1,
            String::new(),
            false,
        )
        .await?;
        Ok(())
    }

    /// Shared-definition trigger used by [`crate::supervisor::Supervisor`] so
    /// worker starts and restarts avoid cloning [`Definition`].
    pub(crate) async fn trigger_arc(
        &self,
        d: Arc<Definition>,
        hash: Arc<str>,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
    ) -> Result<Run, ExecutorError> {
        let (r, _) = self
            .trigger_inner_opt(
                d,
                HashInput::Arc(hash),
                trigger,
                scheduled,
                None,
                1,
                String::new(),
                true,
            )
            .await?;
        Ok(r.expect("trigger_inner_opt(return_run=true) must return Run"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn trigger_inner_opt(
        &self,
        d: Arc<Definition>,
        hash: HashInput,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
        idem: Option<Idempotency>,
        attempt: i64,
        parent: String,
        return_run: bool,
    ) -> Result<(Option<Run>, bool), ExecutorError> {
        let Some(_admit_guard) = self.begin_admission() else {
            return Err(ExecutorError::Shutdown);
        };
        let admission_permit = self.acquire_admission().await?;

        let result = self
            .trigger_under_admission(
                d,
                hash,
                trigger,
                scheduled,
                idem,
                attempt,
                parent,
                return_run,
            )
            .await;

        drop(admission_permit);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn trigger_under_admission(
        &self,
        d: Arc<Definition>,
        hash: HashInput,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
        idem: Option<Idempotency>,
        attempt: i64,
        parent: String,
        return_run: bool,
    ) -> Result<(Option<Run>, bool), ExecutorError> {
        let check_overlap = d.kind == model::KIND_JOB && d.on_overlap == "skip";
        let (closing, overlap) = {
            let st = self.mu.lock();
            (
                st.closing,
                !st.closing
                    && check_overlap
                    && st.by_job.get(&d.name).copied().unwrap_or(0) > 0,
            )
        };
        if closing {
            return Err(ExecutorError::Shutdown);
        }
        if !d.is_enabled() {
            return Err(ExecutorError::Disabled);
        }
        if overlap {
            return self
                .record_skipped(
                    d,
                    hash.into_string(),
                    trigger,
                    scheduled,
                    idem,
                    attempt,
                    parent,
                    "overlap_skip",
                    return_run,
                )
                .await;
        }

        let has_idem = idem.as_ref().is_some_and(|k| !k.key.is_empty());
        let mut slot: Option<SlotGuard> = None;

        if d.kind == model::KIND_JOB {
            // ADR-16 / ADR-25: while metadata storage is failing, triggers
            // without an idempotency key bypass the queue to take free slots
            // directly so jobs keep running.
            let degraded = self.health.down.load(Ordering::Acquire) && !has_idem;
            if self.queueable(trigger)
                && self.queue.depth.load(Ordering::Acquire) > 0
                && !degraded
            {
                return self
                    .enqueue(
                        d,
                        hash.into_string(),
                        trigger,
                        scheduled,
                        idem,
                        attempt,
                        parent,
                        return_run,
                    )
                    .await;
            }
            match self.capacity.try_acquire() {
                Ok(permit) => {
                    permit.forget();
                    slot = Some(SlotGuard::new(self.arc_self()));
                }
                Err(_) => {
                    if self.queueable(trigger) && degraded && self.history_pending() {
                        self.queue.unavailable.fetch_add(1, Ordering::Relaxed);
                        if trigger == "retry" {
                            return Err(ExecutorError::Capacity);
                        }
                        return Err(ExecutorError::QueueUnavailable);
                    }
                    if self.queueable(trigger) {
                        return self
                            .enqueue(
                                d,
                                hash.into_string(),
                                trigger,
                                scheduled,
                                idem,
                                attempt,
                                parent,
                                return_run,
                            )
                            .await;
                    }
                    if trigger == "retry" {
                        return Err(ExecutorError::Capacity);
                    }
                    return self
                        .record_skipped(
                            d,
                            hash.into_string(),
                            trigger,
                            scheduled,
                            idem,
                            attempt,
                            parent,
                            "queue_full",
                            return_run,
                        )
                        .await;
                }
            }
        }

        let id = uuid::Uuid::now_v7().to_string();
        let r = Run {
            id: id.clone(),
            definition_id: d.id,
            job: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            definition_hash: hash.into_string(),
            status: "pending".to_string(),
            trigger: trigger.to_string(),
            attempt,
            parent_run_id: parent,
            scheduled_for: scheduled,
            boot_id: self.boot_id.clone(),
            queued_at: Utc::now(),
            log_ref: format!("file:{id}"),
            ..Default::default()
        };

        if let Some(key) = idem.filter(|k| !k.key.is_empty()) {
            let st = Arc::clone(&self.store);
            let r_clone = r.clone();
            let res = tokio::task::spawn_blocking(move || {
                st.admit_idempotent_run(
                    &r_clone,
                    &key.principal,
                    &key.operation,
                    &key.key,
                    &key.request_hash,
                )
            })
            .await
            .map_err(|e| ExecutorError::Other(format!("admit_idempotent_run join: {e}")))?;

            match res {
                Err(e) => {
                    drop(slot);
                    return Err(ExecutorError::from(e));
                }
                Ok(Some(existing_id)) => {
                    drop(slot);
                    if !return_run {
                        return Ok((None, true));
                    }
                    let st = Arc::clone(&self.store);
                    let existing = tokio::task::spawn_blocking(move || st.run(&existing_id))
                        .await
                        .map_err(|e| ExecutorError::Other(format!("read run join: {e}")))??;
                    return Ok((Some(existing), true));
                }
                Ok(None) => {
                    if let Some(ref mut sg) = slot {
                        sg.disarm();
                    }
                    let ret = if return_run { Some(r.clone()) } else { None };
                    self.launch(r, d, true).await?;
                    return Ok((ret, false));
                }
            }
        }

        let r = match self.admit_row(r, history_synced(&d)).await {
            Err(err) => {
                drop(slot);
                if trigger == "schedule" {
                    if let Some(sched) = scheduled {
                        let st = Arc::clone(&self.store);
                        let def_id = d.id;
                        if let Ok(Ok(existing)) =
                            tokio::task::spawn_blocking(move || st.scheduled_run(def_id, sched))
                                .await
                        {
                            return Ok((if return_run { Some(existing) } else { None }, true));
                        }
                    }
                }
                return Err(err);
            }
            Ok((r, false)) => {
                if d.kind == model::KIND_JOB && d.on_history_unavailable == "skip" {
                    // ADR-19: job opted out of running without a stored row.
                    drop(slot);
                    let skipped = self.skip_unrecorded(r, &d);
                    return Ok((if return_run { Some(skipped) } else { None }, false));
                }
                // ADR-16: execute anyway and let the background writer insert later.
                self.health.deferred.fetch_add(1, Ordering::Relaxed);
                if !self.spool(&r, &d, |it| it.create = true) {
                    self.history_lost(&r, "run row");
                    if let Some(ref mut sg) = slot {
                        sg.disarm();
                    }
                    let ret = if return_run { Some(r.clone()) } else { None };
                    self.launch(r, d, false).await?;
                    return Ok((ret, false));
                }
                r
            }
            Ok((r, true)) => r,
        };

        if let Some(ref mut sg) = slot {
            sg.disarm();
        }
        let ret = if return_run { Some(r.clone()) } else { None };
        self.launch(r, d, true).await?;
        Ok((ret, false))
    }

    /// Stores a new run row before execution via `Store`'s async `MetaWriter`
    /// (zero `spawn_blocking`, zero `Run` clone on happy path via `Arc::try_unwrap`).
    /// Returns `Ok((r, false))` when metadata storage is unavailable (ADR-16).
    async fn admit_row(&self, r: Run, synced: bool) -> Result<(Run, bool), ExecutorError> {
        if self.health.down.load(Ordering::Acquire) && self.history_pending() {
            return Ok((r, false));
        }
        let r_arc = Arc::new(r);
        let res = if synced {
            tokio::time::timeout(
                CREATE_RUN_TIMEOUT,
                self.store.create_run_synced_async(Arc::clone(&r_arc)),
            )
            .await
        } else {
            tokio::time::timeout(
                CREATE_RUN_TIMEOUT,
                self.store.create_run_async(Arc::clone(&r_arc)),
            )
            .await
        };
        let r = Arc::try_unwrap(r_arc).unwrap_or_else(|a| (*a).clone());
        match res {
            Ok(Ok(())) => {
                self.storage_recovered();
                Ok((r, true))
            }
            Ok(Err(err)) => {
                if err.is_storage_unavailable() {
                    self.storage_failed(&err.to_string());
                    Ok((r, false))
                } else {
                    Err(ExecutorError::from(err))
                }
            }
            Err(_) => {
                self.storage_failed("create_run timed out");
                Ok((r, false))
            }
        }
    }

    /// Records a missed scheduled occurrence run (`missed`/`crash_recovery`).
    pub async fn record_missed(
        &self,
        d: Definition,
        def_hash: String,
        count: i64,
        latest: DateTime<Utc>,
    ) -> Result<Run, ExecutorError> {
        let d = Arc::new(d);
        let id = uuid::Uuid::now_v7().to_string();
        let now = Utc::now();
        let r = Run {
            id,
            definition_id: d.id,
            job: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            definition_hash: def_hash,
            status: "missed".to_string(),
            end_reason: "crash_recovery".to_string(),
            trigger: "schedule".to_string(),
            attempt: 1,
            scheduled_for: Some(latest),
            missed_count: count,
            boot_id: self.boot_id.clone(),
            queued_at: now,
            ended_at: Some(now),
            ..Default::default()
        };
        match self.admit_row(r, history_synced(&d)).await {
            Err(err) => {
                let st = Arc::clone(&self.store);
                let def_id = d.id;
                if let Ok(Ok(existing)) =
                    tokio::task::spawn_blocking(move || st.scheduled_run(def_id, latest)).await
                {
                    return Ok(existing);
                }
                Err(err)
            }
            Ok((r, recorded)) => {
                if !recorded {
                    self.defer_record(&r, &d);
                }
                self.notify_finished(&r, &d);
                Ok(r)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_skipped(
        &self,
        d: Arc<Definition>,
        hash: String,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
        idem: Option<Idempotency>,
        attempt: i64,
        parent: String,
        reason: &str,
        return_run: bool,
    ) -> Result<(Option<Run>, bool), ExecutorError> {
        let id = uuid::Uuid::now_v7().to_string();
        let now = Utc::now();
        let r = Run {
            id,
            definition_id: d.id,
            job: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            definition_hash: hash,
            status: "skipped".to_string(),
            end_reason: reason.to_string(),
            trigger: trigger.to_string(),
            attempt,
            parent_run_id: parent,
            scheduled_for: scheduled,
            boot_id: self.boot_id.clone(),
            queued_at: now,
            ended_at: Some(now),
            ..Default::default()
        };
        if let Some(key) = idem.filter(|k| !k.key.is_empty()) {
            let st = Arc::clone(&self.store);
            let r_clone = r.clone();
            let res = tokio::task::spawn_blocking(move || {
                st.admit_idempotent_run(
                    &r_clone,
                    &key.principal,
                    &key.operation,
                    &key.key,
                    &key.request_hash,
                )
            })
            .await
            .map_err(|e| ExecutorError::Other(format!("admit_idempotent_run join: {e}")))??;
            if let Some(existing_id) = res {
                if !return_run {
                    return Ok((None, true));
                }
                let st = Arc::clone(&self.store);
                let existing = tokio::task::spawn_blocking(move || st.run(&existing_id))
                    .await
                    .map_err(|e| ExecutorError::Other(format!("read run join: {e}")))??;
                return Ok((Some(existing), true));
            }
            self.notify_finished(&r, &d);
            return Ok((if return_run { Some(r) } else { None }, false));
        }

        match self.admit_row(r, history_synced(&d)).await {
            Err(err) => {
                if trigger == "schedule" {
                    if let Some(sched) = scheduled {
                        let st = Arc::clone(&self.store);
                        let def_id = d.id;
                        if let Ok(Ok(existing)) =
                            tokio::task::spawn_blocking(move || st.scheduled_run(def_id, sched))
                                .await
                        {
                            return Ok((if return_run { Some(existing) } else { None }, true));
                        }
                    }
                }
                Err(err)
            }
            Ok((r, recorded)) => {
                if !recorded {
                    self.defer_record(&r, &d);
                }
                self.notify_finished(&r, &d);
                Ok((if return_run { Some(r) } else { None }, false))
            }
        }
    }

    fn skip_unrecorded(&self, mut r: Run, d: &Arc<Definition>) -> Run {
        let now = Utc::now();
        let now_mono = Instant::now();
        log_error!(
            "run skipped: metadata storage is unavailable and the job sets on_history_unavailable = skip",
            "run" => &r.id,
            "job" => &d.name
        );
        self.health.deferred.fetch_add(1, Ordering::Relaxed);
        if !self.spool(&r, d, |it| {
            it.create = true;
            it.done = true;
            it.t = Some(Terminal {
                status: "skipped".to_string(),
                reason: "history_unavailable".to_string(),
                code: None,
                signal: String::new(),
                ended: now,
                ended_mono: now_mono,
                bytes: 0,
                truncated: false,
                retry: false,
                usage: None,
            });
        }) {
            self.history_lost(&r, "skipped run row");
        }
        r.status = "skipped".to_string();
        r.end_reason = "history_unavailable".to_string();
        r.ended_at = Some(now);
        self.notify_finished(&r, d);
        r
    }

    fn defer_record(&self, r: &Run, d: &Arc<Definition>) {
        self.health.deferred.fetch_add(1, Ordering::Relaxed);
        if !self.spool(r, d, |it| it.create = true) {
            self.history_lost(r, "run row");
        }
    }

    // ========================================================================
    // Launch & Execution
    // ========================================================================

    /// Launches execution of a run. For jobs, the caller has already acquired
    /// and disarmed the capacity slot, transferring ownership to `launch`.
    async fn launch(&self, r: Run, d: Arc<Definition>, recorded: bool) -> Result<(), ExecutorError> {
        let mut slot = if d.kind == model::KIND_JOB {
            Some(SlotGuard::new(self.arc_self()))
        } else {
            None
        };

        let max_bytes = resolve_log_max(d.log_max);
        let writer_opt = WriterOptions {
            max_bytes,
            max_line: self.max_line,
            drop_new: d.log_on_full == "drop_new",
        };
        // Touches no disk: the run's log task creates the file (ADR-27).
        let writer = self
            .logs
            .open_deferred(&r.id, &d.name, &d.kind, writer_opt);

        let active = ActiveRun::new(r.id.clone(), Arc::clone(&d), !recorded);
        let refused_closing = {
            let mut st = self.mu.lock();
            if st.closing {
                true
            } else {
                st.active.insert(r.id.clone(), Arc::clone(&active));
                *st.by_job.entry(d.name.clone()).or_insert(0) += 1;
                false
            }
        };
        if refused_closing {
            self.logs.forget(&writer);
            self.drop_finalizer(&r.id);
            if recorded {
                if let Err(finish_err) = self
                    .finish_run(
                        &r.id,
                        history_synced(&d),
                        "failed",
                        "start_error",
                        None,
                        "",
                        Utc::now(),
                        0,
                        false,
                        None,
                    )
                    .await
                {
                    log_error!(
                        "persisting refused run failed; recovery will mark it interrupted",
                        "run" => &r.id,
                        "error" => &finish_err
                    );
                }
            }
            drop(slot);
            return Err(ExecutorError::Shutdown);
        }

        // Execution task now owns the slot and active registration.
        if let Some(ref mut sg) = slot {
            sg.disarm();
        }
        let log = RunLog::new(
            Arc::clone(&self.logs),
            writer,
            #[cfg(test)]
            self.system_log_hook.lock().clone(),
        );
        let svc = self.arc_self();
        tokio::spawn(async move {
            svc.execute(r, d, log, active).await;
        });
        Ok(())
    }

    async fn execute(
        self: Arc<Self>,
        mut r: Run,
        d: Arc<Definition>,
        mut log: RunLog,
        a: Arc<ActiveRun>,
    ) {
        let _cleanup = ActiveCleanupGuard {
            svc: Arc::clone(&self),
            is_job: d.kind == model::KIND_JOB,
            active: Arc::clone(&a),
        };

        let res = CatchUnwindFuture(AssertUnwindSafe(
            self.execute_run(&mut r, &d, &mut log, &a),
        ))
        .await;

        if let Err(panic_msg) = res {
            log_error!(
                "run execution panicked",
                "run" => &r.id,
                "job" => &d.name,
                "error" => &panic_msg
            );
            let pgid = a.pgid.load(Ordering::Acquire);
            if pgid > 0 {
                kill_group(pgid, libc::SIGKILL);
                if !a.reaped.load(Ordering::Acquire) {
                    // Reap the direct child leader off the Tokio worker thread
                    // so panics inside `execute_run` never leave zombies.
                    let _ = tokio::task::spawn_blocking(move || reap_wait4(pgid)).await;
                }
            }
            let LogEnd { bytes, truncated } = log.finish(pgid).await;
            self.complete(
                &mut r,
                &d,
                Some(&a),
                Terminal {
                    status: "failed".to_string(),
                    reason: "internal_error".to_string(),
                    code: None,
                    signal: String::new(),
                    ended: Utc::now(),
                    ended_mono: Instant::now(),
                    bytes,
                    truncated,
                    retry: false,
                    usage: None,
                },
            )
            .await;
        }
    }

    async fn execute_run(
        &self,
        r: &mut Run,
        d: &Arc<Definition>,
        log: &mut RunLog,
        a: &Arc<ActiveRun>,
    ) {
        let spec = match self.build_command_spec(d, r) {
            Ok(spec) => spec,
            Err(err) => {
                self.finish_start_error(r, d, a, log, &err).await;
                return;
            }
        };

        let (stdout_r, stdout_w) = match make_pipe() {
            Ok(p) => p,
            Err(err) => {
                drop(spec);
                self.finish_start_error(r, d, a, log, &err.to_string()).await;
                return;
            }
        };
        let (stderr_r, stderr_w) = match make_pipe() {
            Ok(p) => p,
            Err(err) => {
                drop(spec);
                self.finish_start_error(r, d, a, log, &err.to_string()).await;
                return;
            }
        };

        // Drop `cmd` immediately after `spawn()` so the parent's write ends of
        // stdout/stderr are closed right away and EOF is reachable once the
        // child (and any descendants) exit.
        let spawn_res = {
            let mut cmd = build_std_command(&spec, self.dev_null.as_ref(), stdout_w, stderr_w);
            cmd.spawn()
        };
        let child = match spawn_res {
            Ok(c) => c,
            Err(err) => {
                drop(spec);
                self.finish_start_error(r, d, a, log, &err.to_string()).await;
                return;
            }
        };

        let pid = child.id() as i32;
        let pgid = pid;
        drop(child); // Reaped inline via `ChildWaiter` (pidfd + wait4(WNOHANG)).
        // Publish `pgid` immediately so panic cleanup always kills and reaps.
        a.pgid.store(pgid, Ordering::Release);

        // Absolute runtime deadline begins immediately at spawn.
        let timeout_deadline = if d.timeout > 0 {
            Some(Instant::now() + Duration::from_secs(d.timeout as u64))
        } else {
            None
        };
        let started = Utc::now();

        // Capture start_id BEFORE creating `ChildWaiter` (which may reap an
        // already-exited child) so fast-exiting children always retain their
        // `/proc/<pid>/stat` identity.
        let start_id = procstats::read_start_id(pid).unwrap_or_default();
        {
            let mut mon = a.monitor.lock();
            mon.0 = pid;
            mon.1 = start_id.clone();
        }

        // The spec holds the child's whole environment; a worker would keep it
        // in memory for as long as it runs.
        let start_msg = spec.start_msg.to_string();
        drop(spec);

        // From here the log threads own the run's log: start line, output, seal.
        let mut pump_err_rx = Some(log.start(start_msg, Some([stdout_r, stderr_r])));

        // Inline child-exit watcher (zero extra task/oneshot, direct wait4(WNOHANG)).
        let mut waiter = ChildWaiter::new(pid, &a.reaped);

        // Submit `running` transition directly to `Store`'s `MetaWriter` actor
        // (non-blocking push, zero extra task, zero `Run`/`Definition` clone).
        let mut start_rx: Option<oneshot::Receiver<Result<(), StoreError>>> = None;
        if a.unrecorded
            || self.spooled(
                &r.id,
                Some(|it: &mut FinalItem| {
                    it.start = true;
                    it.started = Some(StartInfo {
                        pid,
                        pgid,
                        id: start_id.clone(),
                        at: started,
                    });
                }),
            )
        {
            r.pid = pid;
            r.pgid = pgid;
            r.process_start_id = start_id.clone();
            r.started_at = Some(started);
        } else if !self.health.down.load(Ordering::Acquire) {
            start_rx = Some(self.store.submit_start_run(
                r.id.clone(),
                pid,
                pgid,
                start_id.clone(),
                started,
            ));
        } else {
            if !self.spool(r, d, |it| {
                it.start = true;
                it.started = Some(StartInfo {
                    pid,
                    pgid,
                    id: start_id.clone(),
                    at: started,
                });
            }) {
                self.history_lost(r, "running state");
            }
            r.pid = pid;
            r.pgid = pgid;
            r.process_start_id = start_id.clone();
            r.started_at = Some(started);
        }

        let start_timeout = tokio::time::sleep(START_PERSIST_TIMEOUT);
        tokio::pin!(start_timeout);

        let mut start_err: Option<String> = None;
        let mut stop_rx = a.stop_tx.subscribe();
        let exit_res: Result<ExitResult, io::Error>;
        let mut cause: Option<RunCause> = None;

        let has_timeout = timeout_deadline.is_some();
        let timeout_sleep = match timeout_deadline {
            Some(dl) => OptionSleep::Some(tokio::time::sleep_until(
                tokio::time::Instant::from_std(dl),
            )),
            None => OptionSleep::None,
        };
        tokio::pin!(timeout_sleep);

        loop {
            tokio::select! {
                res = waiter.wait() => {
                    exit_res = res;
                    break;
                }
                start_res = poll_start_persist(
                    &mut start_rx,
                    start_timeout.as_mut(),
                ), if start_rx.is_some() => {
                    start_rx = None;
                    if let Err(err) = self.handle_start_persist_result(
                        r, d, pid, pgid, &start_id, started, start_res,
                    ) {
                        start_err = Some(format!("persist running state: {err}"));
                        kill_group(pgid, libc::SIGKILL);
                        exit_res = waiter.wait().await;
                        break;
                    }
                }
                pump_res = poll_opt_oneshot(&mut pump_err_rx), if pump_err_rx.is_some() => {
                    pump_err_rx = None;
                    if let Ok(pump_err) = pump_res {
                        log_error!("run log pump failed", "run" => &r.id, "error" => &pump_err);
                        exit_res = self
                            .stop_with_note(
                                log,
                                "log pump error; stopping process",
                                pgid,
                                d.grace,
                                &d.stop_signal,
                                &mut waiter,
                                &a.force,
                            )
                            .await;
                        break;
                    }
                    // `Err(RecvError)` means the log task is gone.
                }
                _ = &mut timeout_sleep, if has_timeout => {
                    cause = Some(RunCause::Timeout);
                    exit_res = self
                        .stop_with_note(
                            log,
                            "timeout reached, stopping",
                            pgid,
                            d.grace,
                            &d.stop_signal,
                            &mut waiter,
                            &a.force,
                        )
                        .await;
                    break;
                }
                stop_cause = async {
                    stop_rx
                        .wait_for(|v| v.is_some())
                        .await
                        .ok()
                        .and_then(|v| *v)
                        .unwrap_or(StopCause::Stopped)
                } => {
                    cause = Some(match stop_cause {
                        StopCause::Stopped => RunCause::Stopped,
                        StopCause::Shutdown => RunCause::Shutdown,
                    });
                    let grace = if stop_cause == StopCause::Shutdown {
                        self.shutdown_grace_for(d.grace)
                    } else {
                        d.grace
                    };
                    exit_res = self
                        .stop_with_note(
                            log,
                            "stop requested",
                            pgid,
                            grace,
                            &d.stop_signal,
                            &mut waiter,
                            &a.force,
                        )
                        .await;
                    break;
                }
            }
        }

        // The terminal transition must follow the running transition.
        if start_rx.is_some() {
            let start_res = poll_start_persist(&mut start_rx, start_timeout.as_mut()).await;
            if let Err(err) = self.handle_start_persist_result(
                r, d, pid, pgid, &start_id, started, start_res,
            ) {
                start_err = Some(format!("persist running state: {err}"));
            }
        }

        // A pump error that raced with child exit. The log task keeps and reports
        // later ones itself, because its send fails once this side is closed.
        if let Some(mut rx) = pump_err_rx.take() {
            rx.close();
            if let Ok(pump_err) = rx.try_recv() {
                log_error!("run log pump failed", "run" => &r.id, "error" => &pump_err);
                log.note(format!("log pump error: {pump_err}"));
            }
        }
        if let Some(ref err_msg) = start_err {
            log.note(format!("start error: {err_msg}"));
        }

        // Drain and close the log BEFORE persisting terminal state so a wait=true
        // reader never observes a finished run with an unfinalized tail (unless
        // log storage is stalled: the run does not wait for that, ADR-16).
        let LogEnd { bytes, truncated } = log.finish(pgid).await;

        // Ensure no surviving descendants remain in the process group.
        if group_alive(pgid) {
            kill_group(pgid, libc::SIGKILL);
        }

        let exit_result = exit_res;
        let usage = exit_result.as_ref().ok().and_then(|res| res.usage);
        let (mut status, mut reason, mut code, mut signal) =
            classify(&exit_result, cause, d.success_codes.as_deref().unwrap_or(&[]));

        if let Some(ref err_msg) = start_err {
            log_error!(
                "starting run failed",
                "run" => &r.id,
                "job" => &d.name,
                "error" => err_msg
            );
            status = "failed".to_string();
            reason = "start_error".to_string();
            code = None;
            signal = String::new();
        }

        self.complete(
            r,
            d,
            Some(a),
            Terminal {
                status,
                reason,
                code,
                signal,
                ended: Utc::now(),
                ended_mono: Instant::now(),
                bytes,
                truncated,
                retry: true,
                usage,
            },
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_start_persist_result(
        &self,
        r: &mut Run,
        d: &Arc<Definition>,
        pid: i32,
        pgid: i32,
        start_id: &str,
        started: DateTime<Utc>,
        res: Option<Result<Result<(), StoreError>, oneshot::error::RecvError>>,
    ) -> Result<(), String> {
        match res {
            Some(Ok(Ok(()))) => {
                self.storage_recovered();
            }
            Some(Ok(Err(StoreError::InvalidTransition))) => {
                return Err(StoreError::InvalidTransition.to_string());
            }
            Some(Ok(Err(err))) => {
                self.storage_failed(&err.to_string());
                if !self.spool(r, d, |it| {
                    it.start = true;
                    it.started = Some(StartInfo {
                        pid,
                        pgid,
                        id: start_id.to_string(),
                        at: started,
                    });
                }) {
                    self.history_lost(r, "running state");
                }
            }
            Some(Err(_)) => {
                self.storage_failed("start_run channel closed");
                if !self.spool(r, d, |it| {
                    it.start = true;
                    it.started = Some(StartInfo {
                        pid,
                        pgid,
                        id: start_id.to_string(),
                        at: started,
                    });
                }) {
                    self.history_lost(r, "running state");
                }
            }
            None => {
                self.storage_failed("start_run timed out");
                if !self.spool(r, d, |it| {
                    it.start = true;
                    it.started = Some(StartInfo {
                        pid,
                        pgid,
                        id: start_id.to_string(),
                        at: started,
                    });
                }) {
                    self.history_lost(r, "running state");
                }
            }
        }
        r.pid = pid;
        r.pgid = pgid;
        r.process_start_id = start_id.to_string();
        r.started_at = Some(started);
        Ok(())
    }

    async fn finish_start_error(
        &self,
        r: &mut Run,
        d: &Arc<Definition>,
        a: &ActiveRun,
        log: &mut RunLog,
        err_msg: &str,
    ) {
        log_error!(
            "starting run failed",
            "run" => &r.id,
            "job" => &d.name,
            "error" => err_msg
        );
        log.start(format!("start error: {err_msg}"), None);
        let LogEnd { bytes, truncated } = log.finish(0).await;
        self.complete(
            r,
            d,
            Some(a),
            Terminal {
                status: "failed".to_string(),
                reason: "start_error".to_string(),
                code: None,
                signal: String::new(),
                ended: Utc::now(),
                ended_mono: Instant::now(),
                bytes,
                truncated,
                retry: true,
                usage: None,
            },
        )
        .await;
    }

    async fn complete(
        &self,
        r: &mut Run,
        d: &Arc<Definition>,
        a: Option<&ActiveRun>,
        t: Terminal,
    ) {
        self.record_outcome(r, &t);
        let unrecorded = a.is_some_and(|active| active.unrecorded);
        if unrecorded {
            // Execute without metadata writes.
        } else if self.spooled(
            &r.id,
            Some(|it: &mut FinalItem| {
                it.done = true;
                it.t = Some(t.clone());
            }),
        ) {
            // Row or running state is still queued in finalizer; preserve order.
        } else if !self.health.down.load(Ordering::Acquire) {
            match self
                .finish_run(
                    &r.id,
                    history_synced(d),
                    &t.status,
                    &t.reason,
                    t.code,
                    &t.signal,
                    t.ended,
                    t.bytes,
                    t.truncated,
                    t.usage,
                )
                .await
            {
                Ok(()) => {
                    self.storage_recovered();
                    self.persist_lag.observe(t.ended_mono);
                }
                Err(StoreError::InvalidTransition) => {
                    log_error!(
                        "persisting terminal run state rejected",
                        "run" => &r.id,
                        "status" => &t.status,
                        "error" => "invalid state transition"
                    );
                    return;
                }
                Err(err) => {
                    self.storage_failed(&err.to_string());
                    log_error!(
                        "persisting terminal run state failed; writing it in the background",
                        "run" => &r.id,
                        "status" => &t.status,
                        "error" => &err
                    );
                    if !self.spool(r, d, |it| {
                        it.done = true;
                        it.t = Some(t.clone());
                    }) && !self.is_closing()
                    {
                        self.history_lost(r, "terminal state");
                    }
                }
            }
        } else if !self.spool(r, d, |it| {
            it.done = true;
            it.t = Some(t.clone());
        }) && !self.is_closing()
        {
            self.history_lost(r, "terminal state");
        }

        self.finished(r, d, t);
    }

    fn record_outcome(&self, r: &Run, t: &Terminal) {
        if r.trigger != "startup" {
            return;
        }
        let mut out = r.clone();
        out.status = t.status.clone();
        out.end_reason = t.reason.clone();
        out.exit_code = t.code;
        out.signal = t.signal.clone();
        out.ended_at = Some(t.ended);
        let mut st = self.mu.lock();
        if st.outcomes.len() >= MAX_OUTCOMES {
            if let Some(evict_key) = st.outcomes.keys().next().cloned() {
                st.outcomes.remove(&evict_key);
            }
        }
        st.outcomes.insert(r.id.clone(), out);
    }

    fn finished(&self, r: &mut Run, d: &Definition, t: Terminal) {
        r.status = t.status;
        r.end_reason = t.reason;
        r.exit_code = t.code;
        r.signal = t.signal;
        r.ended_at = Some(t.ended);
        r.resource_usage = t.usage;
        self.notify_finished(r, d);
        if t.retry {
            self.schedule_retry(r, d);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_run(
        &self,
        id: &str,
        synced: bool,
        status: &str,
        reason: &str,
        code: Option<i32>,
        signal: &str,
        ended: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        #[cfg(test)]
        {
            let hook = self.finish_hook.lock().clone();
            if let Some(hook) = hook {
                hook(id)?;
            }
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut last_err: Option<StoreError> = None;
        for attempt in 0..5u32 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(last_err.unwrap_or_else(|| {
                    StoreError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "persist terminal run state timed out",
                    ))
                }));
            }
            let res = if synced {
                tokio::time::timeout(
                    remaining,
                    self.store.finish_run_synced_async(
                        id.to_string(),
                        status.to_string(),
                        reason.to_string(),
                        code,
                        signal.to_string(),
                        ended,
                        bytes,
                        truncated,
                        usage,
                    ),
                )
                .await
            } else {
                tokio::time::timeout(
                    remaining,
                    self.store.finish_run_with_usage_async(
                        id.to_string(),
                        status.to_string(),
                        reason.to_string(),
                        code,
                        signal.to_string(),
                        ended,
                        bytes,
                        truncated,
                        usage,
                    ),
                )
                .await
            };
            match res {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(StoreError::InvalidTransition)) => {
                    return Err(StoreError::InvalidTransition);
                }
                Ok(Err(err)) => last_err = Some(err),
                Err(_) => {
                    return Err(StoreError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "persist terminal run state timed out",
                    )));
                }
            }
            if attempt < 4 {
                let backoff = Duration::from_millis(50u64 << attempt);
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                tokio::time::sleep(backoff.min(remaining)).await;
            }
        }
        Err(last_err
            .unwrap_or_else(|| StoreError::Io(io::Error::other("persist terminal run state failed"))))
    }

    fn notify_finished(&self, r: &Run, d: &Definition) {
        let cb = self.mu.lock().on_finished.clone();
        if let Some(cb) = cb {
            if let Err(panic_err) = fault::call(|| -> Result<(), ()> {
                cb(r, d);
                Ok(())
            }) {
                log_error!(
                    "run completion callback panicked",
                    "run" => &r.id,
                    "job" => &d.name,
                    "error" => &panic_err,
                    "stack" => &panic_err.stack
                );
            }
        }
    }

    /// Terminates the process group. The note goes to the log threads first, so
    /// log I/O never delays the signal.
    #[allow(clippy::too_many_arguments)]
    async fn stop_with_note(
        &self,
        log: &RunLog,
        note: &str,
        pgid: i32,
        grace_secs: i64,
        stop_signal: &str,
        waiter: &mut ChildWaiter<'_>,
        force: &CancellationToken,
    ) -> Result<ExitResult, io::Error> {
        log.note(note.to_string());
        stop_group(pgid, grace_secs, stop_signal, waiter, force).await
    }

    // ========================================================================
    // Stop, Shutdown & Crash Recovery Cleanup
    // ========================================================================

    /// Stops an active run or cancels a queued run.
    pub async fn stop(&self, run_id: &str) -> Result<(), ExecutorError> {
        if self.stop_active(run_id) {
            return Ok(());
        }
        let permit = match tokio::time::timeout(
            Duration::from_secs(5),
            self.acquire_admission(),
        )
        .await
        {
            Ok(Ok(p)) => p,
            _ => return Err(ExecutorError::NotFound),
        };
        let res = if self.stop_active(run_id) {
            Ok(())
        } else {
            let st = Arc::clone(&self.store);
            let id_s = run_id.to_string();
            let now = Utc::now();
            match tokio::time::timeout(
                Duration::from_secs(5),
                tokio::task::spawn_blocking(move || st.cancel_queued(&id_s, now)),
            )
            .await
            {
                Ok(Ok(Ok(()))) => {
                    self.queue.depth.fetch_sub(1, Ordering::AcqRel);
                    Ok(())
                }
                Ok(Ok(Err(StoreError::InvalidTransition))) => Err(ExecutorError::NotFound),
                Ok(Ok(Err(err))) => {
                    log_error!(
                        "cancelling queued run failed",
                        "run" => run_id,
                        "error" => &err
                    );
                    Err(ExecutorError::NotFound)
                }
                Ok(Err(err)) => {
                    log_error!(
                        "cancelling queued run failed",
                        "run" => run_id,
                        "error" => &err
                    );
                    Err(ExecutorError::NotFound)
                }
                Err(_) => {
                    log_error!(
                        "cancelling queued run timed out",
                        "run" => run_id
                    );
                    Err(ExecutorError::NotFound)
                }
            }
        };
        drop(permit);
        res
    }

    /// Stops an active run as part of daemon shutdown (applying
    /// `scheduler.shutdown_grace` cap).
    pub fn stop_for_shutdown(&self, run_id: &str) -> bool {
        let active = self.mu.lock().active.get(run_id).cloned();
        if let Some(a) = active {
            a.cancel(StopCause::Shutdown);
            true
        } else {
            false
        }
    }

    fn stop_active(&self, run_id: &str) -> bool {
        let active = self.mu.lock().active.get(run_id).cloned();
        if let Some(a) = active {
            a.cancel(StopCause::Stopped);
            true
        } else {
            false
        }
    }

    /// Begins shutdown without waiting: rejects new triggers, cancels waiting
    /// admissions, and stops background loops. Safe to call repeatedly.
    pub fn begin_shutdown(&self) {
        let mut st = self.mu.lock();
        if st.closing {
            return;
        }
        st.closing = true;
        let bg_done = st.bg_tasks == 0;
        drop(st);
        self.stopping.cancel();
        if bg_done {
            self.bg_done_tx.send_replace(true);
        }
    }

    /// Stops admission, cancels all active runs (with `shutdown_grace` cap),
    /// force-kills remaining process groups on timeout, and joins in-flight
    /// admissions and background tasks.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), ExecutorError> {
        self.begin_shutdown();
        let deadline = tokio::time::Instant::now() + timeout;

        let runs: Vec<Arc<ActiveRun>> = {
            let st = self.mu.lock();
            let list: Vec<Arc<ActiveRun>> = st.active.values().cloned().collect();
            for a in &list {
                a.cancel(StopCause::Shutdown);
            }
            list
        };

        let mut timed_out = false;
        for a in &runs {
            if a.is_done() {
                continue;
            }
            let mut rx = a.subscribe_done();
            if *rx.borrow() {
                continue;
            }
            if tokio::time::timeout_at(deadline, rx.wait_for(|&done| done))
                .await
                .is_err()
            {
                timed_out = true;
                break;
            }
        }

        if timed_out {
            for remaining in &runs {
                remaining.force.cancel();
                let pgid = remaining.pgid.load(Ordering::Acquire);
                if pgid > 0 {
                    kill_group(pgid, libc::SIGKILL);
                }
            }
            let join_deadline = tokio::time::Instant::now() + FORCED_RUN_JOIN;
            for remaining in &runs {
                if remaining.is_done() {
                    continue;
                }
                let mut rx = remaining.subscribe_done();
                if *rx.borrow() {
                    continue;
                }
                if tokio::time::timeout_at(join_deadline, rx.wait_for(|&done| done))
                    .await
                    .is_err()
                {
                    return Err(ExecutorError::Other("shutdown timed out".to_string()));
                }
            }
            return Err(ExecutorError::Other("shutdown timed out".to_string()));
        }

        // Wait for in-flight admissions to finish unwinding.
        loop {
            let notified = self.admissions_zero.notified();
            if self.mu.lock().in_flight_admissions == 0 {
                break;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Err(ExecutorError::Other(
                    "shutdown timed out waiting for admissions".to_string(),
                ));
            }
        }

        // Wait for background loops (finalizer, queue, retry) to exit.
        let mut bg_rx = self.bg_done_tx.subscribe();
        if !*bg_rx.borrow()
            && tokio::time::timeout_at(deadline, bg_rx.wait_for(|&done| done))
                .await
                .is_err()
        {
            return Err(ExecutorError::Other(
                "shutdown timed out waiting for background loops".to_string(),
            ));
        }

        Ok(())
    }

    /// Terminates surviving process groups from a previous daemon instance on
    /// the same kernel boot when PID + `process_start_id` still match.
    pub fn cleanup_recovered(&self, runs: &[Run]) {
        if !cfg!(target_os = "linux") {
            return;
        }
        for r in runs {
            if r.boot_id == self.boot_id
                && r.pgid > 0
                && r.pid > 0
                && !r.process_start_id.is_empty()
                && procstats::read_start_id(r.pid).ok().as_deref()
                    == Some(r.process_start_id.as_str())
            {
                kill_group(r.pgid, libc::SIGTERM);
                std::thread::sleep(Duration::from_millis(100));
                kill_group(r.pgid, libc::SIGKILL);
            }
        }
    }

    // ========================================================================
    // Durable Execution Queue (ADR-9 & ADR-25)
    // ========================================================================

    /// Counts the persisted queue after a restart, sets both `depth` and
    /// `backlog`, and wakes `queue_loop` when non-empty.
    pub async fn resume_queue(&self) -> Result<(), ExecutorError> {
        let st = Arc::clone(&self.store);
        let stats = tokio::task::spawn_blocking(move || st.queue_stats())
            .await
            .map_err(|e| ExecutorError::Other(format!("read execution queue join: {e}")))??;
        let depth = stats.depth as i64;
        self.queue.depth.store(depth, Ordering::Release);
        self.queue.backlog.store(depth, Ordering::Release);
        if stats.depth > 0 {
            log_info!(
                "execution queue recovered",
                "queued" => stats.depth,
                "bytes" => stats.bytes
            );
            if self.start_bg_loop(BgLoop::Queue, |svc| async move {
                svc.queue_loop().await;
            }) {
                self.queue.wake.notify_one();
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue(
        &self,
        d: Arc<Definition>,
        hash: String,
        trigger: &str,
        scheduled: Option<DateTime<Utc>>,
        idem: Option<Idempotency>,
        attempt: i64,
        parent: String,
        return_run: bool,
    ) -> Result<(Option<Run>, bool), ExecutorError> {
        let id = uuid::Uuid::now_v7().to_string();
        let r = Run {
            id: id.clone(),
            definition_id: d.id,
            job: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            definition_hash: hash.clone(),
            status: "queued".to_string(),
            trigger: trigger.to_string(),
            attempt,
            parent_run_id: parent.clone(),
            scheduled_for: scheduled,
            boot_id: self.boot_id.clone(),
            queued_at: Utc::now(),
            log_ref: format!("file:{id}"),
            ..Default::default()
        };

        let key = idem.clone().filter(|k| !k.key.is_empty());
        let lim = self.queue_limits();
        let unique = d.on_overlap == "skip";
        let st = Arc::clone(&self.store);
        let r_clone = r.clone();

        // ADR-25: caller holds admission lock; bound DB write to CREATE_RUN_TIMEOUT.
        // A timeout does not stop the blocking write, so `decided` settles who
        // wins: the write claims it right before committing, or the caller
        // claims it on giving up and the write rolls back.
        let decided = Arc::new(AtomicBool::new(false));
        let claim = Arc::clone(&decided);
        let mut write = tokio::task::spawn_blocking(move || {
            st.enqueue_run_if(&r_clone, key.as_ref(), &lim, unique, || {
                !claim.swap(true, Ordering::AcqRel)
            })
        });
        let res = tokio::time::timeout(CREATE_RUN_TIMEOUT, &mut write).await;

        match res {
            Ok(Ok(Ok(Some(replay_id)))) => {
                if !return_run {
                    return Ok((None, true));
                }
                let st = Arc::clone(&self.store);
                let existing = tokio::task::spawn_blocking(move || st.run(&replay_id))
                    .await
                    .map_err(|e| ExecutorError::Other(format!("read replayed run join: {e}")))??;
                return Ok((Some(existing), true));
            }
            Ok(Ok(Ok(None))) => {
                self.storage_recovered();
                self.queue_item_stored();
                return Ok((if return_run { Some(r) } else { None }, false));
            }
            Ok(Ok(Err(StoreError::QueueDuplicate))) => {
                return self
                    .record_skipped(
                        d,
                        hash,
                        trigger,
                        scheduled,
                        idem,
                        attempt,
                        parent,
                        "overlap_skip",
                        return_run,
                    )
                    .await;
            }
            Ok(Ok(Err(StoreError::QueueFull))) => {
                self.queue.rejected.fetch_add(1, Ordering::Relaxed);
                if trigger == "retry" {
                    return Err(ExecutorError::Capacity);
                }
                if trigger == "manual" {
                    return Err(ExecutorError::QueueFull);
                }
                return self
                    .record_skipped(
                        d,
                        hash,
                        trigger,
                        scheduled,
                        idem,
                        attempt,
                        parent,
                        "queue_full",
                        return_run,
                    )
                    .await;
            }
            Ok(Ok(Err(StoreError::IdempotencyConflict))) => {
                return Err(ExecutorError::IdempotencyConflict);
            }
            Ok(Ok(Err(StoreError::IdempotencyKeyExists))) => {
                return Err(ExecutorError::Store(StoreError::IdempotencyKeyExists));
            }
            Ok(Ok(Err(err))) => {
                if trigger == "schedule" {
                    if let Some(sched) = scheduled {
                        let st = Arc::clone(&self.store);
                        let def_id = d.id;
                        if let Ok(Ok(existing)) =
                            tokio::task::spawn_blocking(move || st.scheduled_run(def_id, sched))
                                .await
                        {
                            return Ok((if return_run { Some(existing) } else { None }, true));
                        }
                    }
                }
                if err.is_storage_unavailable() {
                    self.storage_failed(&err.to_string());
                }
            }
            Ok(Err(join_err)) => {
                self.storage_failed(&join_err.to_string());
            }
            Err(_) => {
                if decided.swap(true, Ordering::AcqRel) {
                    // The commit is already in progress and cannot be taken
                    // back; if it succeeds, the run must not sit uncounted in
                    // the queue.
                    let svc = self.arc_self();
                    tokio::spawn(async move {
                        if let Ok(Ok(None)) = write.await {
                            svc.queue_item_stored();
                        }
                    });
                }
                self.storage_failed("enqueue_run timed out");
            }
        }

        self.queue.unavailable.fetch_add(1, Ordering::Relaxed);
        if trigger == "retry" {
            return Err(ExecutorError::Capacity);
        }
        Err(ExecutorError::QueueUnavailable)
    }

    /// Counts a queue item that was just committed and wakes the queue loop.
    fn queue_item_stored(&self) {
        self.queue.depth.fetch_add(1, Ordering::AcqRel);
        if self.start_bg_loop(BgLoop::Queue, |svc| async move {
            svc.queue_loop().await;
        }) {
            self.queue.wake.notify_one();
        }
    }

    async fn queue_loop(self: Arc<Self>) {
        let mut served: HashMap<i64, u64> = HashMap::new();
        let mut tick: u64 = 0;
        let mut next_start: Option<Instant> = None;
        let mut backoff = QUEUE_BACKOFF_MIN;

        loop {
            if self.is_closing() {
                return;
            }
            let step_res = CatchUnwindFuture(AssertUnwindSafe(self.drain_step(
                &mut served,
                &mut tick,
                &mut next_start,
            )))
            .await;

            let wait = match step_res {
                Ok(Ok(DrainWait::Immediate)) => {
                    backoff = QUEUE_BACKOFF_MIN;
                    continue;
                }
                Ok(Ok(DrainWait::Sleep(d))) => {
                    backoff = QUEUE_BACKOFF_MIN;
                    Some(d)
                }
                Ok(Ok(DrainWait::UntilWoken)) => {
                    backoff = QUEUE_BACKOFF_MIN;
                    None
                }
                Ok(Ok(DrainWait::Stop)) => return,
                Ok(Err(err)) => {
                    if self.is_closing() {
                        return;
                    }
                    log_error!(
                        "execution queue drain failed; retrying",
                        "error" => &err,
                        "retry_in" => format!("{}ms", backoff.as_millis())
                    );
                    let d = backoff;
                    backoff = (backoff * 2).min(QUEUE_BACKOFF_MAX);
                    Some(d)
                }
                Err(panic_msg) => {
                    if self.is_closing() {
                        return;
                    }
                    log_error!(
                        "execution queue drain panicked; retrying",
                        "error" => &panic_msg,
                        "retry_in" => format!("{}ms", backoff.as_millis())
                    );
                    let d = backoff;
                    backoff = (backoff * 2).min(QUEUE_BACKOFF_MAX);
                    Some(d)
                }
            };

            match wait {
                None => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => return,
                        _ = self.queue.wake.notified() => {}
                    }
                }
                Some(d) => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => return,
                        _ = self.queue.wake.notified() => {}
                        _ = tokio::time::sleep(d) => {}
                    }
                }
            }
        }
    }

    async fn drain_step(
        &self,
        served: &mut HashMap<i64, u64>,
        tick: &mut u64,
        next_start: &mut Option<Instant>,
    ) -> Result<DrainWait, String> {
        if self.queue.depth.load(Ordering::Acquire) <= 0 {
            return Ok(DrainWait::UntilWoken);
        }

        let now = Utc::now();
        let st = Arc::clone(&self.store);
        let expired_ids = tokio::task::spawn_blocking(move || {
            st.expire_queued(now, QUEUE_EXPIRE_BATCH)
        })
        .await
        .map_err(|e| format!("expire queued runs join: {e}"))?
        .map_err(|e| format!("expire queued runs: {e}"))?;

        if !expired_ids.is_empty() {
            let n = expired_ids.len() as i64;
            self.queue.left(n);
            self.queue.expired.fetch_add(n, Ordering::Relaxed);
            log_warn!(
                "queued runs expired before capacity freed up",
                "count" => n,
                "max_age" => format!("{}s", self.queue_opt.max_age.as_secs())
            );
            if expired_ids.len() == QUEUE_EXPIRE_BATCH {
                return Ok(DrainWait::Immediate);
            }
        }

        if self.queue.depth.load(Ordering::Acquire) <= 0 {
            return Ok(DrainWait::UntilWoken);
        }

        // ADR-25: only the startup backlog is paced at `drain_rate`; live
        // queued items start immediately as slots free up.
        let paced = self.queue.backlog.load(Ordering::Acquire) > 0;
        if paced {
            if let Some(ns) = *next_start {
                let now_mono = Instant::now();
                if ns > now_mono {
                    return self.until_expiry(Some(ns - now_mono)).await;
                }
            }
        }

        let mut slot = match self.capacity.try_acquire() {
            Ok(permit) => {
                permit.forget();
                SlotGuard::for_drain(self.arc_self())
            }
            Err(_) => {
                return self.until_expiry(None).await;
            }
        };

        let admission_permit = match self.acquire_admission().await {
            Ok(p) => p,
            Err(_) => return Ok(DrainWait::Stop),
        };

        if self.is_closing() {
            drop(admission_permit);
            return Ok(DrainWait::Stop);
        }

        let item = self.next_queue_item(served).await?;
        let Some(item) = item else {
            // Depth mirror drifted; resync from SQLite.
            let st = Arc::clone(&self.store);
            let stats = tokio::task::spawn_blocking(move || st.queue_stats())
                .await
                .map_err(|e| format!("queue_stats join: {e}"))?
                .map_err(|e| format!("queue_stats: {e}"))?;
            let depth = stats.depth as i64;
            self.queue.depth.store(depth, Ordering::Release);
            let cur_backlog = self.queue.backlog.load(Ordering::Acquire);
            self.queue
                .backlog
                .store(cur_backlog.min(depth), Ordering::Release);
            drop(admission_permit);
            return Ok(DrainWait::Immediate);
        };

        *tick += 1;
        served.insert(item.definition_id, *tick);

        let outcome = self.start_queued(&item).await;
        drop(admission_permit);

        match outcome {
            Ok(StartQueuedOutcome::Started) => {
                slot.disarm();
                self.queue.left(1);
                if served.len() > 4096 {
                    served.clear();
                }
                if paced {
                    let interval = Duration::from_nanos(
                        1_000_000_000 / (self.queue_opt.drain_rate.max(1) as u64),
                    );
                    *next_start = Some(Instant::now() + interval);
                }
                Ok(DrainWait::Immediate)
            }
            Ok(StartQueuedOutcome::Dropped { notify }) => {
                drop(slot);
                self.queue.left(1);
                if served.len() > 4096 {
                    served.clear();
                }
                if let Some((dropped_run, def)) = notify {
                    self.notify_finished(&dropped_run, &def);
                }
                Ok(DrainWait::Immediate)
            }
            Ok(StartQueuedOutcome::Shutdown) => Ok(DrainWait::Stop),
            Err(err) => Err(err),
        }
    }

    async fn until_expiry(&self, base: Option<Duration>) -> Result<DrainWait, String> {
        let st = Arc::clone(&self.store);
        let next_exp = tokio::task::spawn_blocking(move || st.next_queue_expiry())
            .await
            .map_err(|e| format!("read next queue expiry join: {e}"))?
            .map_err(|e| format!("read next queue expiry: {e}"))?;
        let Some(at) = next_exp else {
            return Ok(match base {
                Some(d) => DrainWait::Sleep(d),
                None => DrainWait::UntilWoken,
            });
        };
        let now_us = Utc::now().timestamp_micros();
        let diff_us = at.timestamp_micros().saturating_sub(now_us);
        let until = if diff_us <= 1000 {
            Duration::from_millis(1)
        } else {
            Duration::from_micros(diff_us as u64)
        };
        let chosen = match base {
            Some(b) => b.min(until),
            None => until,
        };
        Ok(DrainWait::Sleep(chosen))
    }

    async fn next_queue_item(
        &self,
        served: &HashMap<i64, u64>,
    ) -> Result<Option<QueueItem>, String> {
        let st = Arc::clone(&self.store);
        let heads = tokio::task::spawn_blocking(move || st.queue_heads(QUEUE_HEAD_WINDOW))
            .await
            .map_err(|e| format!("read queue heads join: {e}"))?
            .map_err(|e| format!("read queue heads: {e}"))?;
        let mut best: Option<QueueItem> = None;
        for h in heads {
            let h_tick = served.get(&h.definition_id).copied().unwrap_or(0);
            let replace = match &best {
                None => true,
                Some(b) => h_tick < served.get(&b.definition_id).copied().unwrap_or(0),
            };
            if replace {
                best = Some(h);
            }
        }
        Ok(best)
    }

    async fn start_queued(&self, item: &QueueItem) -> Result<StartQueuedOutcome, String> {
        let st = Arc::clone(&self.store);
        let run_id = item.run_id.clone();
        let mut run = tokio::task::spawn_blocking(move || st.run(&run_id))
            .await
            .map_err(|e| format!("read queued run {} join: {e}", item.run_id))?
            .map_err(|e| format!("read queued run {}: {e}", item.run_id))?;

        if run.status != "queued" {
            return self.drop_queued_item(&run, "queue_inconsistent", None).await;
        }

        let st = Arc::clone(&self.store);
        let job_name = run.job.clone();
        let def_res = tokio::task::spawn_blocking(move || st.definition(&job_name))
            .await
            .map_err(|e| format!("read queued definition {} join: {e}", run.job))?;

        if Utc::now().timestamp_micros() >= item.expires_us {
            self.queue.expired.fetch_add(1, Ordering::Relaxed);
            let notify = match def_res {
                Ok((current, _))
                    if current.id == item.definition_id && current.is_enabled() =>
                {
                    Some(current)
                }
                _ => None,
            };
            return self.drop_queued_item(&run, "queue_expired", notify).await;
        }

        let (current, hash) = match def_res {
            Err(StoreError::NotFound) => {
                return self.drop_queued_item(&run, "definition_removed", None).await;
            }
            Err(err) => {
                return Err(format!("read queued definition {}: {err}", run.job));
            }
            Ok((current, hash)) => (current, hash),
        };

        if current.id != item.definition_id || current.kind != model::KIND_JOB {
            return self.drop_queued_item(&run, "definition_removed", None).await;
        }
        if !current.is_enabled() {
            return self
                .drop_queued_item(&run, "definition_disabled", None)
                .await;
        }
        if run.trigger == "retry" && run.attempt - 1 > current.retries {
            return self
                .drop_queued_item(&run, "retry_budget", Some(current))
                .await;
        }
        if current.on_overlap == "skip" && self.active_count(&current.name) > 0 {
            return self
                .drop_queued_item(&run, "overlap_skip", Some(current))
                .await;
        }

        if self.is_closing() {
            return Ok(StartQueuedOutcome::Shutdown);
        }

        let st = Arc::clone(&self.store);
        let r_id = run.id.clone();
        let rev = current.revision;
        let hash_clone = hash.clone();
        let boot_id = self.boot_id.clone();
        let deq_res = tokio::task::spawn_blocking(move || {
            st.dequeue_run(&r_id, rev, &hash_clone, &boot_id)
        })
        .await
        .map_err(|e| format!("dequeue run {} join: {e}", run.id))?;

        match deq_res {
            Err(StoreError::InvalidTransition) => {
                return Ok(StartQueuedOutcome::Dropped { notify: None });
            }
            Err(err) => {
                return Err(format!("dequeue run {}: {err}", run.id));
            }
            Ok(()) => {}
        }

        run.status = "pending".to_string();
        run.revision = current.revision;
        run.definition_hash = hash;
        run.boot_id = self.boot_id.clone();

        let current = Arc::new(current);
        let run_job = current.name.clone();
        if let Err(launch_err) = self.launch(run, current, true).await {
            if !matches!(launch_err, ExecutorError::Shutdown) {
                log_error!(
                    "starting queued run failed",
                    "run" => &item.run_id,
                    "job" => &run_job,
                    "error" => &launch_err
                );
            }
        }
        Ok(StartQueuedOutcome::Started)
    }

    async fn drop_queued_item(
        &self,
        run: &Run,
        reason: &str,
        mut notify: Option<Definition>,
    ) -> Result<StartQueuedOutcome, String> {
        let now = Utc::now();
        let st = Arc::clone(&self.store);
        let r_id = run.id.clone();
        let reason_s = reason.to_string();
        let res = tokio::task::spawn_blocking(move || st.drop_queued(&r_id, &reason_s, now))
            .await
            .map_err(|e| format!("end queued run {} join: {e}", run.id))?;
        match res {
            Ok(()) => {}
            Err(StoreError::InvalidTransition) => {
                notify = None;
            }
            Err(err) => {
                return Err(format!("end queued run {}: {err}", run.id));
            }
        }
        self.queue.dropped.fetch_add(1, Ordering::Relaxed);
        log_warn!(
            "queued run dropped",
            "run" => &run.id,
            "job" => &run.job,
            "reason" => reason
        );
        let notify_pair = notify.map(|def| {
            let mut dropped = run.clone();
            dropped.status = "skipped".to_string();
            dropped.end_reason = reason.to_string();
            dropped.ended_at = Some(now);
            (dropped, def)
        });
        Ok(StartQueuedOutcome::Dropped {
            notify: notify_pair,
        })
    }

    // ========================================================================
    // Bounded Pending Retries (ADR-9)
    // ========================================================================

    fn schedule_retry(&self, r: &Run, d: &Definition) {
        if d.kind != model::KIND_JOB || r.status != "failed" || r.attempt > d.retries {
            return;
        }
        let delay = if d.retry_delay <= 0 {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(d.retry_delay as u64)
        };
        self.add_retry(RetryItem {
            due: Instant::now() + delay,
            seq: 0,
            run_id: r.id.clone(),
            name: d.name.clone(),
            def_id: d.id,
            revision: r.revision,
            hash: r.definition_hash.clone(),
            attempt: r.attempt,
            scheduled: r.scheduled_for,
            delay,
        });
    }

    fn add_retry(&self, mut it: RetryItem) {
        if !self.start_bg_loop(BgLoop::Retry, |svc| async move {
            svc.retry_loop().await;
        }) {
            return;
        }
        let mut guard = self.retries.mu.lock();
        if guard.heap.len() >= self.queue_opt.max_pending_retries {
            let n = self.retries.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if guard.evidence.len() >= RETRY_EVIDENCE_CAP {
                guard.evidence.pop_front();
                self.retries.lost.fetch_add(1, Ordering::Relaxed);
            }
            let job = it.name.clone();
            let run_id = it.run_id.clone();
            guard.evidence.push_back(it);
            drop(guard);
            if n == 1 || n % 1000 == 0 {
                log_error!(
                    "pending retry budget exhausted; retry dropped (recorded as skipped/retry_dropped)",
                    "job" => &job,
                    "run" => &run_id,
                    "limit" => self.queue_opt.max_pending_retries,
                    "dropped_total" => n
                );
            }
            self.retries.wake.notify_one();
            return;
        }
        guard.next_seq += 1;
        it.seq = guard.next_seq;
        guard.heap.push(Reverse(it));
        drop(guard);
        self.retries.wake.notify_one();
    }

    async fn retry_loop(self: Arc<Self>) {
        loop {
            if let Err(panic_msg) =
                CatchUnwindFuture(AssertUnwindSafe(self.retry_step())).await
            {
                log_error!("retry scheduler panicked", "error" => &panic_msg);
            }
            if self.is_closing() {
                return;
            }
            let (wait, pending_evidence) = {
                let guard = self.retries.mu.lock();
                let wait = guard
                    .heap
                    .peek()
                    .map(|Reverse(top)| top.due.saturating_duration_since(Instant::now()));
                (wait, !guard.evidence.is_empty())
            };
            if pending_evidence || wait == Some(Duration::ZERO) {
                continue;
            }
            match wait {
                None => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => return,
                        _ = self.retries.wake.notified() => {}
                    }
                }
                Some(d) => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => return,
                        _ = self.retries.wake.notified() => {}
                        _ = tokio::time::sleep(d) => {}
                    }
                }
            }
        }
    }

    async fn retry_step(&self) {
        self.persist_retry_evidence().await;
        let now = Instant::now();
        let mut due = Vec::new();
        {
            let mut guard = self.retries.mu.lock();
            while due.len() < RETRY_BATCH {
                if let Some(Reverse(top)) = guard.heap.peek() {
                    if top.due <= now {
                        due.push(guard.heap.pop().unwrap().0);
                        continue;
                    }
                }
                break;
            }
        }
        for it in due {
            if self.is_closing() {
                return;
            }
            let run_id = it.run_id.clone();
            let job = it.name.clone();
            if let Err(panic_msg) =
                CatchUnwindFuture(AssertUnwindSafe(self.retry_now(it))).await
            {
                log_error!(
                    "job retry panicked",
                    "run" => &run_id,
                    "job" => &job,
                    "error" => &panic_msg
                );
            }
        }
    }

    async fn retry_now(&self, mut it: RetryItem) {
        let st = Arc::clone(&self.store);
        let name = it.name.clone();
        let def_res = tokio::task::spawn_blocking(move || st.definition(&name)).await;
        let (current, hash) = match def_res {
            Ok(Ok(pair)) => pair,
            Ok(Err(StoreError::NotFound)) => return,
            Ok(Err(err)) => {
                if !self.is_closing() {
                    // ADR-16: unreadable DB must not cancel the retry.
                    log_error!(
                        "reading retry definition failed; retrying later",
                        "job" => &it.name,
                        "run" => &it.run_id,
                        "error" => &err
                    );
                    it.due = Instant::now() + it.delay.max(Duration::from_secs(1));
                    self.add_retry(it);
                }
                return;
            }
            Err(join_err) => {
                if !self.is_closing() {
                    log_error!(
                        "reading retry definition failed; retrying later",
                        "job" => &it.name,
                        "run" => &it.run_id,
                        "error" => &join_err
                    );
                    it.due = Instant::now() + it.delay.max(Duration::from_secs(1));
                    self.add_retry(it);
                }
                return;
            }
        };

        if current.id != it.def_id
            || current.kind != model::KIND_JOB
            || !current.is_enabled()
            || it.attempt > current.retries
        {
            return;
        }

        let res = self
            .trigger_inner_opt(
                Arc::new(current),
                HashInput::Owned(hash),
                "retry",
                it.scheduled,
                None,
                it.attempt + 1,
                it.run_id.clone(),
                false,
            )
            .await;

        match res {
            Ok(_) | Err(ExecutorError::Shutdown) => {}
            Err(ExecutorError::Capacity) => {
                log_info!(
                    "job retry deferred: concurrent run capacity is full",
                    "job" => &it.name,
                    "run" => &it.run_id,
                    "attempt" => it.attempt + 1
                );
                it.due = Instant::now() + it.delay;
                self.add_retry(it);
            }
            Err(err) => {
                if !self.is_closing() {
                    log_error!(
                        "job retry trigger failed",
                        "job" => &it.name,
                        "run" => &it.run_id,
                        "error" => &err
                    );
                }
            }
        }
    }

    async fn persist_retry_evidence(&self) {
        let items: Vec<RetryItem> = {
            let mut guard = self.retries.mu.lock();
            guard.evidence.drain(..).collect()
        };
        for (i, it) in items.iter().enumerate() {
            if self.is_closing() {
                return;
            }
            let now = Utc::now();
            let run = Run {
                id: uuid::Uuid::now_v7().to_string(),
                definition_id: it.def_id,
                job: it.name.clone(),
                kind: model::KIND_JOB.to_string(),
                revision: it.revision,
                definition_hash: it.hash.clone(),
                status: "skipped".to_string(),
                end_reason: "retry_dropped".to_string(),
                trigger: "retry".to_string(),
                attempt: it.attempt + 1,
                parent_run_id: it.run_id.clone(),
                scheduled_for: it.scheduled,
                boot_id: self.boot_id.clone(),
                queued_at: now,
                ended_at: Some(now),
                ..Default::default()
            };
            let st = Arc::clone(&self.store);
            let res = tokio::time::timeout(
                Duration::from_secs(5),
                tokio::task::spawn_blocking(move || st.create_run(&run)),
            )
            .await;
            if !matches!(res, Ok(Ok(Ok(())))) {
                self.retries
                    .lost
                    .fetch_add((items.len() - i) as i64, Ordering::Relaxed);
                let err_str = match res {
                    Ok(Ok(Err(e))) => e.to_string(),
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => "timed out".to_string(),
                    Ok(Ok(Ok(()))) => unreachable!(),
                };
                log_error!(
                    "recording dropped retry failed; the drop is only in the log and counters",
                    "run" => &it.run_id,
                    "job" => &it.name,
                    "error" => &err_str
                );
                return;
            }
        }
    }

    // ========================================================================
    // Deferred Run-History Finalizer (ADR-16)
    // ========================================================================

    fn spool(&self, r: &Run, d: &Arc<Definition>, update: impl FnOnce(&mut FinalItem)) -> bool {
        {
            let mut st = self.mu.lock();
            if st.closing {
                return false;
            }
            if !st.finalizing.contains_key(&r.id) {
                if st.finalizing.len() >= self.queue_opt.max_finalizers {
                    return false;
                }
                st.next_final_gen += 1;
                let generation = st.next_final_gen;
                let next_try = if self.health.down.load(Ordering::Acquire) {
                    Instant::now() + FINALIZER_BACKOFF_MIN
                } else {
                    Instant::now()
                };
                st.finalizing.insert(
                    r.id.clone(),
                    FinalItem {
                        generation,
                        r: r.clone(),
                        d: Arc::clone(d),
                        create: false,
                        start: false,
                        started: None,
                        done: false,
                        t: None,
                        token: 0,
                        backoff: FINALIZER_BACKOFF_MIN,
                        next_try,
                        attempts: 0,
                    },
                );
            }
            let it = st.finalizing.get_mut(&r.id).unwrap();
            let had_terminal = it.done;
            update(it);
            if it.done && !had_terminal {
                if let Some(ref t) = it.t {
                    it.token = self.persist_lag.start_pending(t.ended_mono);
                }
            }
        }
        if !self.start_bg_loop(BgLoop::Finalizer, |svc| async move {
            svc.finalize_loop().await;
        }) {
            self.drop_finalizer(&r.id);
            return false;
        }
        self.finals_wake.notify_one();
        true
    }

    fn spooled(&self, id: &str, update: Option<impl FnOnce(&mut FinalItem)>) -> bool {
        let mut st = self.mu.lock();
        let Some(it) = st.finalizing.get_mut(id) else {
            return false;
        };
        let mut updated = false;
        if let Some(f) = update {
            let had_terminal = it.done;
            f(it);
            if it.done && !had_terminal {
                if let Some(ref t) = it.t {
                    it.token = self.persist_lag.start_pending(t.ended_mono);
                }
            }
            updated = true;
        }
        drop(st);
        if updated {
            self.finals_wake.notify_one();
        }
        true
    }

    fn drop_finalizer(&self, id: &str) {
        let mut st = self.mu.lock();
        if let Some(it) = st.finalizing.remove(id) {
            if it.done {
                self.persist_lag.end_pending(it.token);
            }
        }
    }

    fn abandon_finalizers(&self) {
        let ids: Vec<String> = {
            let mut st = self.mu.lock();
            let mut ids = Vec::with_capacity(st.finalizing.len());
            for (id, it) in st.finalizing.drain() {
                if it.done {
                    self.persist_lag.end_pending(it.token);
                }
                ids.push(id);
            }
            ids
        };
        for id in ids {
            log_warn!(
                "run history left unwritten at shutdown; a stored nonterminal row is marked interrupted at the next start",
                "run" => &id
            );
        }
    }

    async fn finalize_loop(self: Arc<Self>) {
        let mut global = FINALIZER_BACKOFF_MIN;
        loop {
            if self.is_closing() {
                self.abandon_finalizers();
                return;
            }
            let failed_early = match CatchUnwindFuture(AssertUnwindSafe(self.finalize_pass())).await
            {
                Ok(fe) => fe,
                Err(panic_msg) => {
                    log_error!("run history writer panicked", "error" => &panic_msg);
                    true
                }
            };
            let wait = if failed_early {
                let d = global;
                global = (global * 2).min(FINALIZER_BACKOFF_MAX);
                Some(d)
            } else {
                global = FINALIZER_BACKOFF_MIN;
                self.until_next_finalizer()
            };
            if wait == Some(Duration::ZERO) {
                continue;
            }
            match wait {
                None => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => {
                            self.abandon_finalizers();
                            return;
                        }
                        _ = self.finals_wake.notified() => {}
                    }
                }
                Some(d) => {
                    tokio::select! {
                        _ = self.stopping.cancelled() => {
                            self.abandon_finalizers();
                            return;
                        }
                        _ = self.finals_wake.notified() => {}
                        _ = tokio::time::sleep(d) => {}
                    }
                }
            }
        }
    }

    fn until_next_finalizer(&self) -> Option<Duration> {
        let st = self.mu.lock();
        let now = Instant::now();
        let mut next: Option<Duration> = None;
        for it in st.finalizing.values() {
            let d = it.next_try.saturating_duration_since(now);
            next = Some(match next {
                None => d,
                Some(cur) => cur.min(d),
            });
        }
        next
    }

    async fn finalize_pass(&self) -> bool {
        let now = Instant::now();
        let mut views: Vec<FinalItemView> = {
            let st = self.mu.lock();
            st.finalizing
                .values()
                .filter(|it| it.next_try <= now)
                .map(|it| FinalItemView {
                    generation: it.generation,
                    r: it.r.clone(),
                    synced: history_synced(&it.d),
                    create: it.create,
                    start: it.start,
                    started: it.started.clone(),
                    done: it.done,
                    t: it.t.clone(),
                })
                .collect()
        };
        views.sort_by_key(|v| v.r.queued_at);

        let mut streak = 0usize;
        for v in views {
            if self.is_closing() {
                return false;
            }
            match self.write_history(&v).await {
                Ok(()) => {
                    self.storage_recovered();
                    streak = 0;
                }
                Err(HistoryWriteErr::Rejected(msg)) => {
                    log_error!(
                        "deferred run history rejected",
                        "run" => &v.r.id,
                        "error" => &msg
                    );
                    self.drop_finalizer(&v.r.id);
                    streak = 0;
                }
                Err(HistoryWriteErr::Retryable(msg)) => {
                    self.storage_failed(&msg);
                    let (attempts, backoff) = {
                        let mut st = self.mu.lock();
                        if let Some(it) = st.finalizing.get_mut(&v.r.id) {
                            if it.generation == v.generation {
                                it.attempts += 1;
                                it.backoff = (it.backoff * 2).min(FINALIZER_BACKOFF_MAX);
                                it.next_try = Instant::now() + it.backoff;
                                (it.attempts, it.backoff)
                            } else {
                                (0, FINALIZER_BACKOFF_MIN)
                            }
                        } else {
                            (0, FINALIZER_BACKOFF_MIN)
                        }
                    };
                    log_error!(
                        "writing deferred run history failed; retrying",
                        "run" => &v.r.id,
                        "attempts" => attempts,
                        "retry_in" => format!("{}ms", backoff.as_millis()),
                        "error" => &msg
                    );
                    streak += 1;
                    if streak >= FINALIZER_FAIL_STREAK {
                        return true;
                    }
                }
            }
        }
        false
    }

    async fn write_history(&self, v: &FinalItemView) -> Result<(), HistoryWriteErr> {
        if v.create {
            let r_arc = Arc::new(v.r.clone());
            let res = if v.synced {
                tokio::time::timeout(
                    HISTORY_WRITE_TIMEOUT,
                    self.store.create_run_synced_async(r_arc),
                )
                .await
            } else {
                tokio::time::timeout(HISTORY_WRITE_TIMEOUT, self.store.create_run_async(r_arc))
                    .await
            };

            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if !err.is_constraint_error() {
                        return Err(HistoryWriteErr::Retryable(err.to_string()));
                    }
                    // A previous attempt may have committed before reporting an
                    // error; otherwise another run already recorded the
                    // scheduled occurrence.
                    let st = Arc::clone(&self.store);
                    let id = v.r.id.clone();
                    let lookup = tokio::time::timeout(
                        HISTORY_WRITE_TIMEOUT,
                        tokio::task::spawn_blocking(move || st.run(&id)),
                    )
                    .await;
                    if !matches!(lookup, Ok(Ok(Ok(_)))) {
                        return Err(HistoryWriteErr::Rejected(format!(
                            "another run already recorded this scheduled occurrence: {err}"
                        )));
                    }
                }
                Err(_) => {
                    return Err(HistoryWriteErr::Retryable(
                        "create_run timed out".to_string(),
                    ))
                }
            }

            let on_run_stored = {
                let mut st = self.mu.lock();
                if let Some(it) = st.finalizing.get_mut(&v.r.id) {
                    if it.generation == v.generation {
                        it.create = false;
                    }
                }
                st.on_run_stored.clone()
            };
            log_info!("recorded deferred run", "run" => &v.r.id, "job" => &v.r.job);
            if let Some(cb) = on_run_stored {
                let id = v.r.id.clone();
                if let Err(panic_err) = fault::call(|| -> Result<(), ()> {
                    cb(id);
                    Ok(())
                }) {
                    log_error!(
                        "run-stored callback panicked",
                        "run" => &v.r.id,
                        "error" => &panic_err,
                        "stack" => &panic_err.stack
                    );
                }
            }
        }

        if v.start {
            if let Some(ref info) = v.started {
                let res = tokio::time::timeout(
                    HISTORY_WRITE_TIMEOUT,
                    self.store.start_run_async(
                        v.r.id.clone(),
                        info.pid,
                        info.pgid,
                        info.id.clone(),
                        info.at,
                    ),
                )
                .await;
                match res {
                    Ok(Ok(())) | Ok(Err(StoreError::InvalidTransition)) => {}
                    Ok(Err(e)) => return Err(HistoryWriteErr::Retryable(e.to_string())),
                    Err(_) => {
                        return Err(HistoryWriteErr::Retryable(
                            "start_run timed out".to_string(),
                        ))
                    }
                }
            }
            let mut st = self.mu.lock();
            if let Some(it) = st.finalizing.get_mut(&v.r.id) {
                if it.generation == v.generation {
                    it.start = false;
                }
            }
        }

        if v.done {
            if let Some(ref t) = v.t {
                #[cfg(test)]
                {
                    let hook = self.finish_hook.lock().clone();
                    if let Some(hook) = hook {
                        if let Err(err) = hook(&v.r.id) {
                            if matches!(err, StoreError::InvalidTransition) {
                                return Err(HistoryWriteErr::Rejected(err.to_string()));
                            }
                            return Err(HistoryWriteErr::Retryable(err.to_string()));
                        }
                    }
                }
                let res = if v.synced {
                    tokio::time::timeout(
                        HISTORY_WRITE_TIMEOUT,
                        self.store.finish_run_synced_async(
                            v.r.id.clone(),
                            t.status.clone(),
                            t.reason.clone(),
                            t.code,
                            t.signal.clone(),
                            t.ended,
                            t.bytes,
                            t.truncated,
                            t.usage,
                        ),
                    )
                    .await
                } else {
                    tokio::time::timeout(
                        HISTORY_WRITE_TIMEOUT,
                        self.store.finish_run_with_usage_async(
                            v.r.id.clone(),
                            t.status.clone(),
                            t.reason.clone(),
                            t.code,
                            t.signal.clone(),
                            t.ended,
                            t.bytes,
                            t.truncated,
                            t.usage,
                        ),
                    )
                    .await
                };
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(StoreError::InvalidTransition)) => {
                        return Err(HistoryWriteErr::Rejected(
                            StoreError::InvalidTransition.to_string(),
                        ));
                    }
                    Ok(Err(e)) => return Err(HistoryWriteErr::Retryable(e.to_string())),
                    Err(_) => {
                        return Err(HistoryWriteErr::Retryable(
                            "finish_run timed out".to_string(),
                        ))
                    }
                }
                log_info!(
                    "persisted terminal run state after retry",
                    "run" => &v.r.id,
                    "status" => &t.status
                );
                self.persist_lag.observe(t.ended_mono);
            }
        }

        let wake = {
            let mut st = self.mu.lock();
            let retire = st.finalizing.get(&v.r.id).is_some_and(|it| {
                it.generation == v.generation && !it.create && !it.start && (v.done || !it.done)
            });
            if retire {
                if let Some(it) = st.finalizing.remove(&v.r.id) {
                    if it.done {
                        self.persist_lag.end_pending(it.token);
                    }
                }
                false
            } else {
                true
            }
        };
        if wake {
            self.finals_wake.notify_one();
        }
        Ok(())
    }

    // ========================================================================
    // Command, Identity & Environment Construction
    // ========================================================================

    fn build_command_spec<'a>(&'a self, d: &'a Definition, r: &'a Run) -> Result<CommandSpec<'a>, String> {
        let (cred, mut home, start_msg) = if d.run_as.is_empty() {
            #[cfg(test)]
            let hook = self.current_user_hook.lock().clone();
            #[cfg(not(test))]
            let hook: Option<()> = None;

            #[cfg(test)]
            if let Some(hook) = hook {
                match hook() {
                    Ok(pw) => (
                        None,
                        Cow::Owned(pw.home_dir),
                        Cow::Owned(format!("process started as {}", pw.username)),
                    ),
                    Err(_) => (
                        None,
                        Cow::Borrowed(""),
                        Cow::Owned(format!("process started as {}", self.euid)),
                    ),
                }
            } else {
                // Borrow cached daemon identity: 0 syscalls, 0 allocations.
                (
                    None,
                    Cow::Borrowed(self.default_identity.0.as_str()),
                    Cow::Borrowed(self.default_start_msg.as_str()),
                )
            }
            #[cfg(not(test))]
            {
                let _ = hook;
                // Borrow cached daemon identity: 0 syscalls, 0 allocations.
                (
                    None,
                    Cow::Borrowed(self.default_identity.0.as_str()),
                    Cow::Borrowed(self.default_start_msg.as_str()),
                )
            }
        } else {
            resolve_custom_identity(self.euid, &d.run_as)?
        };

        build_command_spec_with_identity(
            d,
            r,
            self.trusted_path.as_deref(),
            Cow::Borrowed(self.default_path.as_str()),
            cred,
            &mut home,
            start_msg,
            self.inherited_env.as_deref(),
        )
    }
}

enum HashInput {
    Owned(String),
    Arc(Arc<str>),
}

impl HashInput {
    fn into_string(self) -> String {
        match self {
            Self::Owned(s) => s,
            Self::Arc(a) => a.to_string(),
        }
    }
}

/// Stack-pinned optional sleep avoiding any `tokio::time::Sleep` construction
/// when a job has `timeout == 0`.
enum OptionSleep {
    None,
    Some(tokio::time::Sleep),
}

impl Future for OptionSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: structural pinning to the inner `Sleep`; `Some` is never
        // moved or replaced after polling begins.
        unsafe {
            match self.get_unchecked_mut() {
                OptionSleep::None => Poll::Pending,
                OptionSleep::Some(sleep) => Pin::new_unchecked(sleep).poll(cx),
            }
        }
    }
}

/// Polls `rx` first before touching `timeout`, so an already-completed
/// `MetaWriter` `start_run` avoids even registering on Tokio's timer wheel.
async fn poll_start_persist(
    rx: &mut Option<oneshot::Receiver<Result<(), StoreError>>>,
    mut timeout: Pin<&mut tokio::time::Sleep>,
) -> Option<Result<Result<(), StoreError>, oneshot::error::RecvError>> {
    std::future::poll_fn(|cx| {
        let Some(r) = rx.as_mut() else {
            return Poll::Pending;
        };
        if let Poll::Ready(res) = Pin::new(r).poll(cx) {
            return Poll::Ready(Some(res));
        }
        if timeout.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

async fn poll_opt_oneshot<T>(
    rx: &mut Option<oneshot::Receiver<T>>,
) -> Result<T, oneshot::error::RecvError> {
    std::future::poll_fn(|cx| match rx.as_mut() {
        Some(r) => Pin::new(r).poll(cx),
        None => Poll::Pending,
    })
    .await
}

#[derive(Clone, Copy)]
enum BgLoop {
    Finalizer,
    Queue,
    Retry,
}

enum DrainWait {
    Immediate,
    Sleep(Duration),
    UntilWoken,
    Stop,
}

enum StartQueuedOutcome {
    Started,
    Dropped { notify: Option<(Run, Definition)> },
    Shutdown,
}

enum HistoryWriteErr {
    Rejected(String),
    Retryable(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunCause {
    Timeout,
    Stopped,
    Shutdown,
}

// ============================================================================
// Command, Identity, Environment & Secret Resolution
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Credential {
    uid: u32,
    gid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PasswdEntry {
    uid: u32,
    gid: u32,
    username: String,
    home_dir: String,
}

#[derive(Debug)]
enum CommandArgs<'a> {
    Shell(&'a str),
    Argv(&'a [String]),
}

type EnvPairs<'a> = Vec<(Cow<'a, OsStr>, Cow<'a, OsStr>)>;
type ResolvedIdentity<'a> = (Option<Credential>, Cow<'a, str>, Cow<'a, str>);

#[derive(Debug)]
struct CommandSpec<'a> {
    program: Cow<'a, str>,
    args: CommandArgs<'a>,
    env: EnvPairs<'a>,
    dir: Option<Cow<'a, Path>>,
    cred: Option<Credential>,
    start_msg: Cow<'a, str>,
}

fn history_synced(d: &Definition) -> bool {
    d.kind == model::KIND_JOB && d.on_history_unavailable == "skip"
}

fn resolve_log_max(value: i64) -> i64 {
    let v = if value == 0 { 100 } else { value };
    v.saturating_mul(1 << 20)
}

fn open_dev_null() -> Option<OwnedFd> {
    // SAFETY: NUL-terminated static path; `O_CLOEXEC` prevents leaking the
    // descriptor into concurrently spawned children.
    let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd >= 0 {
        Some(unsafe { OwnedFd::from_raw_fd(fd) })
    } else {
        None
    }
}

#[cfg(test)]
fn build_command_spec_inner<'a>(
    d: &'a Definition,
    r: &'a Run,
    paths: Option<&'a [String]>,
    user_hook: Option<CurrentUserHook>,
) -> Result<CommandSpec<'a>, String> {
    let euid = unsafe { libc::geteuid() };
    let (cred, mut home, start_msg) = if d.run_as.is_empty() {
        let current = if let Some(hook) = user_hook {
            hook()
        } else {
            lookup_passwd_by_uid(euid)
        };
        match current {
            Ok(pw) => (
                None,
                Cow::Owned(pw.home_dir),
                Cow::Owned(format!("process started as {}", pw.username)),
            ),
            Err(_) => (
                None,
                Cow::Borrowed(""),
                Cow::Owned(format!("process started as {euid}")),
            ),
        }
    } else {
        resolve_custom_identity(euid, &d.run_as)?
    };
    let default_path = match paths {
        Some(tp) => Cow::Owned(tp.join(":")),
        None => Cow::Borrowed("/usr/bin:/bin"),
    };
    build_command_spec_with_identity(
        d,
        r,
        paths,
        default_path,
        cred,
        &mut home,
        start_msg,
        None,
    )
}

fn build_command_spec_with_identity<'a>(
    d: &'a Definition,
    r: &'a Run,
    paths: Option<&'a [String]>,
    default_path: Cow<'a, str>,
    cred: Option<Credential>,
    home: &mut Cow<'a, str>,
    start_msg: Cow<'a, str>,
    cached_inherited: Option<&'a [(OsString, OsString, bool)]>,
) -> Result<CommandSpec<'a>, String> {
    trustedpath::validate(paths).map_err(|e| format!("trusted PATH: {e}"))?;
    let env = build_environment(d, home.clone(), r, default_path, cached_inherited)?;

    let (raw_program, args) = match d.argv.as_deref() {
        Some(argv) if !argv.is_empty() => (argv[0].as_str(), CommandArgs::Argv(&argv[1..])),
        _ => (d.shell.as_str(), CommandArgs::Shell(d.command.as_str())),
    };

    let program = if let Some(tp) = paths {
        if !Path::new(raw_program).is_absolute() && !raw_program.contains('/') {
            Cow::Owned(trustedpath::look_path(raw_program, tp)?)
        } else {
            trusted_executable(raw_program)?
        }
    } else {
        trusted_executable(raw_program)?
    };

    // Numeric UID without a passwd entry has no known home: accept only an
    // explicit absolute job env.HOME, never the daemon's ambient HOME.
    if home.is_empty() {
        for (k, v) in &env {
            if &**k == OsStr::new("HOME") {
                *home = Cow::Owned(v.to_string_lossy().into_owned());
            }
        }
        if !home.is_empty() && !Path::new(home.as_ref()).is_absolute() {
            return Err(
                "env.HOME must be an absolute path when the daemon UID has no passwd home"
                    .to_string(),
            );
        }
    }

    let dir: Option<Cow<'a, Path>> = if d.working_dir.is_empty() {
        if home.is_empty() {
            None
        } else {
            Some(match home {
                Cow::Borrowed(h) => Cow::Borrowed(Path::new(*h)),
                Cow::Owned(h) => Cow::Owned(PathBuf::from(h.as_str())),
            })
        }
    } else if d.working_dir == "~" {
        if home.is_empty() {
            return Err(
                "working_dir uses ~ but HOME is unavailable; set env.HOME or an absolute working_dir"
                    .to_string(),
            );
        }
        Some(match home {
            Cow::Borrowed(h) => Cow::Borrowed(Path::new(*h)),
            Cow::Owned(h) => Cow::Owned(PathBuf::from(h.as_str())),
        })
    } else if let Some(after) = d.working_dir.strip_prefix("~/") {
        if home.is_empty() {
            return Err(
                "working_dir uses ~ but HOME is unavailable; set env.HOME or an absolute working_dir"
                    .to_string(),
            );
        }
        Some(Cow::Owned(Path::new(home.as_ref()).join(after)))
    } else {
        Some(Cow::Borrowed(Path::new(d.working_dir.as_str())))
    };

    Ok(CommandSpec {
        program,
        args,
        env,
        dir,
        cred,
        start_msg,
    })
}

fn build_std_command(
    spec: &CommandSpec<'_>,
    dev_null: Option<&OwnedFd>,
    stdout_w: OwnedFd,
    stderr_w: OwnedFd,
) -> Command {
    let mut cmd = Command::new(spec.program.as_ref());
    match spec.args {
        CommandArgs::Shell(command) => {
            cmd.arg("-c").arg(command);
        }
        CommandArgs::Argv(args) => {
            cmd.args(args);
        }
    }
    cmd.env_clear();
    for (k, v) in &spec.env {
        cmd.env(&**k, &**v);
    }
    let stdin_stdio = match dev_null.and_then(|fd| fd.try_clone().ok()) {
        Some(cloned) => Stdio::from(cloned),
        None => Stdio::null(),
    };
    cmd.stdin(stdin_stdio);
    cmd.stdout(Stdio::from(stdout_w));
    cmd.stderr(Stdio::from(stderr_w));

    if let Some(c) = spec.cred {
        // The directory is entered as the target user, after `setuid`: std's
        // `current_dir` would enter it as root, which lets a job start where
        // its user has no access and fails on a home only that user can open.
        // A path with a NUL byte is left to `current_dir`, which reports it.
        let dir = match spec.dir.as_deref() {
            None => None,
            Some(dir) => match CString::new(dir.as_os_str().as_bytes()) {
                Ok(path) => Some(path),
                Err(_) => {
                    cmd.current_dir(dir);
                    None
                }
            },
        };
        // SAFETY: `setpgid`, `setgroups`, `setgid`, `setuid`, and `chdir` are
        // async-signal-safe syscalls and no allocation happens inside `pre_exec`.
        unsafe {
            cmd.pre_exec(move || {
                if libc::setpgid(0, 0) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::setgroups(0, std::ptr::null()) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::setgid(c.gid) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::setuid(c.uid) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if let Some(ref dir) = dir {
                    if libc::chdir(dir.as_ptr()) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    } else {
        if let Some(ref dir) = spec.dir {
            cmd.current_dir(dir.as_ref());
        }
        // Avoid `pre_exec` so std uses `posix_spawn(POSIX_SPAWN_SETPGROUP)`
        // (vfork) instead of full `fork()`, avoiding page-table copies and
        // COW faults under multi-threaded load.
        cmd.process_group(0);
    }
    cmd
}

fn trusted_executable<'a>(program: &'a str) -> Result<Cow<'a, str>, String> {
    if Path::new(program).is_absolute() {
        return Ok(Cow::Borrowed(program));
    }
    if program.contains('/') {
        return Err("executable path must be absolute or a bare trusted-path name".to_string());
    }
    for dir in ["/usr/bin", "/bin"] {
        let candidate = Path::new(dir).join(program);
        if let Ok(meta) = fs::metadata(&candidate) {
            if !meta.is_dir() && (meta.permissions().mode() & 0o111) != 0 {
                return Ok(Cow::Owned(candidate.to_string_lossy().into_owned()));
            }
        }
    }
    Err(format!("executable {program:?} not found in trusted PATH"))
}

fn resolve_custom_identity<'a>(
    euid: u32,
    run_as: &str,
) -> Result<ResolvedIdentity<'a>, String> {
    if euid != 0 {
        return Err("run_as requires a root daemon".to_string());
    }
    let (name, group_name) = match run_as.split_once(':') {
        Some((u, g)) => (u, g),
        None => (run_as, ""),
    };

    let pw = if let Ok(uid) = name.parse::<u32>() {
        lookup_passwd_by_uid(uid)?
    } else {
        lookup_passwd_by_name(name)?
    };
    let uid = pw.uid;
    let mut gid = pw.gid;
    if !group_name.is_empty() {
        gid = lookup_group_gid(group_name)?;
    }
    let cred = if euid == 0 || uid != euid {
        Some(Credential { uid, gid })
    } else {
        None
    };
    Ok((
        cred,
        Cow::Owned(pw.home_dir),
        Cow::Owned(format!("process started as {}", pw.username)),
    ))
}

fn lookup_passwd_by_uid(uid: u32) -> Result<PasswdEntry, String> {
    // Fast path: 1 KiB stack buffer handles typical passwd entries with 0 heap allocs.
    let mut stack_buf = [0u8; 1024];
    let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let rc = unsafe {
        libc::getpwuid_r(
            uid,
            &mut pwd,
            stack_buf.as_mut_ptr() as *mut libc::c_char,
            stack_buf.len(),
            &mut result,
        )
    };
    if rc == 0 {
        if result.is_null() {
            return Err(format!("user uid {uid} not found"));
        }
        return Ok(passwd_to_entry(&pwd));
    }
    if rc != libc::ERANGE {
        return Err(io::Error::from_raw_os_error(rc).to_string());
    }

    let mut buf = vec![0u8; 2048];
    loop {
        let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwuid_r(
                uid,
                &mut pwd,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            if buf.len() >= 1 << 20 {
                return Err("passwd entry exceeds buffer limit".to_string());
            }
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc).to_string());
        }
        if result.is_null() {
            return Err(format!("user uid {uid} not found"));
        }
        return Ok(passwd_to_entry(&pwd));
    }
}

fn lookup_passwd_by_name(name: &str) -> Result<PasswdEntry, String> {
    let cname = CString::new(name).map_err(|_| "invalid username".to_string())?;
    let mut stack_buf = [0u8; 1024];
    let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let rc = unsafe {
        libc::getpwnam_r(
            cname.as_ptr(),
            &mut pwd,
            stack_buf.as_mut_ptr() as *mut libc::c_char,
            stack_buf.len(),
            &mut result,
        )
    };
    if rc == 0 {
        if result.is_null() {
            return Err(format!("user {name:?} not found"));
        }
        return Ok(passwd_to_entry(&pwd));
    }
    if rc != libc::ERANGE {
        return Err(io::Error::from_raw_os_error(rc).to_string());
    }

    let mut buf = vec![0u8; 2048];
    loop {
        let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwnam_r(
                cname.as_ptr(),
                &mut pwd,
                buf.as_mut_ptr() as *mut libc::c_char,
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            if buf.len() >= 1 << 20 {
                return Err("passwd entry exceeds buffer limit".to_string());
            }
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc).to_string());
        }
        if result.is_null() {
            return Err(format!("user {name:?} not found"));
        }
        return Ok(passwd_to_entry(&pwd));
    }
}

fn passwd_to_entry(pwd: &libc::passwd) -> PasswdEntry {
    let username = if pwd.pw_name.is_null() {
        pwd.pw_uid.to_string()
    } else {
        unsafe { CStr::from_ptr(pwd.pw_name) }
            .to_string_lossy()
            .into_owned()
    };
    let home_dir = if pwd.pw_dir.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(pwd.pw_dir) }
            .to_string_lossy()
            .into_owned()
    };
    PasswdEntry {
        uid: pwd.pw_uid,
        gid: pwd.pw_gid,
        username,
        home_dir,
    }
}

fn lookup_group_gid(name_or_id: &str) -> Result<u32, String> {
    if let Ok(cname) = CString::new(name_or_id) {
        let mut stack_buf = [0u8; 1024];
        let mut grp: libc::group = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrnam_r(
                cname.as_ptr(),
                &mut grp,
                stack_buf.as_mut_ptr() as *mut libc::c_char,
                stack_buf.len(),
                &mut result,
            )
        };
        if rc == 0 && !result.is_null() {
            return Ok(grp.gr_gid);
        }
        if rc == libc::ERANGE {
            let mut buf = vec![0u8; 2048];
            loop {
                let mut grp: libc::group = unsafe { std::mem::zeroed() };
                let mut result: *mut libc::group = std::ptr::null_mut();
                let rc = unsafe {
                    libc::getgrnam_r(
                        cname.as_ptr(),
                        &mut grp,
                        buf.as_mut_ptr() as *mut libc::c_char,
                        buf.len(),
                        &mut result,
                    )
                };
                if rc == libc::ERANGE {
                    if buf.len() >= 1 << 20 {
                        return Err("group entry exceeds buffer limit".to_string());
                    }
                    buf.resize(buf.len() * 2, 0);
                    continue;
                }
                if rc == 0 && !result.is_null() {
                    return Ok(grp.gr_gid);
                }
                break;
            }
        }
    }
    if let Ok(gid) = name_or_id.parse::<u32>() {
        let mut stack_buf = [0u8; 1024];
        let mut grp: libc::group = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrgid_r(
                gid,
                &mut grp,
                stack_buf.as_mut_ptr() as *mut libc::c_char,
                stack_buf.len(),
                &mut result,
            )
        };
        if rc == 0 && !result.is_null() {
            return Ok(grp.gr_gid);
        }
        if rc == libc::ERANGE {
            let mut buf = vec![0u8; 2048];
            loop {
                let mut grp: libc::group = unsafe { std::mem::zeroed() };
                let mut result: *mut libc::group = std::ptr::null_mut();
                let rc = unsafe {
                    libc::getgrgid_r(
                        gid,
                        &mut grp,
                        buf.as_mut_ptr() as *mut libc::c_char,
                        buf.len(),
                        &mut result,
                    )
                };
                if rc == libc::ERANGE {
                    if buf.len() >= 1 << 20 {
                        return Err("group entry exceeds buffer limit".to_string());
                    }
                    buf.resize(buf.len() * 2, 0);
                    continue;
                }
                if rc == 0 && !result.is_null() {
                    return Ok(grp.gr_gid);
                }
                break;
            }
        }
    }
    Err(format!("group {name_or_id:?} not found"))
}

fn snapshot_inherited_env() -> Vec<(OsString, OsString, bool)> {
    let mut out = Vec::new();
    for (k, v) in std::env::vars_os() {
        let ks = k.to_string_lossy();
        if ks.starts_with("MINICROND_") {
            continue;
        }
        let is_identity = matches!(ks.as_ref(), "HOME" | "USER" | "LOGNAME");
        out.push((k, v, is_identity));
    }
    out
}

fn build_environment<'a>(
    d: &'a Definition,
    home: Cow<'a, str>,
    r: &'a Run,
    default_path: Cow<'a, str>,
    cached_inherited: Option<&'a [(OsString, OsString, bool)]>,
) -> Result<EnvPairs<'a>, String> {
    let extra_cap = d.env.as_ref().map_or(0, BTreeMap::len)
        + d.secret_env.as_ref().map_or(0, BTreeMap::len)
        + 8;

    let mut env: Vec<(Cow<'a, OsStr>, Cow<'a, OsStr>)> = if d.env_base == "inherit" {
        if let Some(cached) = cached_inherited {
            let mut inherited = Vec::with_capacity(cached.len() + extra_cap);
            let skip_identity = home.is_empty();
            for (k, v, is_identity) in cached {
                if skip_identity && *is_identity {
                    continue;
                }
                inherited.push((Cow::Borrowed(k.as_os_str()), Cow::Borrowed(v.as_os_str())));
            }
            inherited.push((
                Cow::Borrowed(OsStr::new("TZ")),
                Cow::Borrowed(OsStr::new(d.timezone.as_str())),
            ));
            inherited
        } else {
            let mut inherited = Vec::with_capacity(extra_cap + 16);
            for (k, v) in std::env::vars_os() {
                let ks = k.to_string_lossy();
                if ks.starts_with("MINICROND_") {
                    continue;
                }
                if home.is_empty() && matches!(ks.as_ref(), "HOME" | "USER" | "LOGNAME") {
                    continue;
                }
                inherited.push((Cow::Owned(k), Cow::Owned(v)));
            }
            inherited.push((
                Cow::Borrowed(OsStr::new("TZ")),
                Cow::Borrowed(OsStr::new(d.timezone.as_str())),
            ));
            inherited
        }
    } else {
        let mut clean = Vec::with_capacity(extra_cap);
        let path_os = match default_path {
            Cow::Borrowed(p) => Cow::Borrowed(OsStr::new(p)),
            Cow::Owned(p) => Cow::Owned(OsString::from(p)),
        };
        clean.push((Cow::Borrowed(OsStr::new("PATH")), path_os));
        clean.push((
            Cow::Borrowed(OsStr::new("TZ")),
            Cow::Borrowed(OsStr::new(d.timezone.as_str())),
        ));
        if !home.is_empty() {
            let home_os = match home {
                Cow::Borrowed(h) => Cow::Borrowed(OsStr::new(h)),
                Cow::Owned(h) => Cow::Owned(OsString::from(h)),
            };
            clean.push((Cow::Borrowed(OsStr::new("HOME")), home_os));
        }
        clean
    };

    if !d.env_file.is_empty() {
        let file_env = read_env_file(&d.env_file).map_err(|e| format!("read env_file: {e}"))?;
        for (k, v) in file_env {
            env.push((Cow::Owned(k), Cow::Owned(v)));
        }
    }
    if let Some(ref map) = d.env {
        for (k, v) in map {
            env.push((
                Cow::Borrowed(OsStr::new(k.as_str())),
                Cow::Borrowed(OsStr::new(v.as_str())),
            ));
        }
    }
    if let Some(ref secrets) = d.secret_env {
        for (k, ref_str) in secrets {
            let value = resolve_secret(ref_str)
                .map_err(|e| format!("resolve secret_env {k}: {e}"))?;
            env.push((
                Cow::Borrowed(OsStr::new(k.as_str())),
                Cow::Owned(value),
            ));
        }
    }
    env.push((
        Cow::Borrowed(OsStr::new("MINICROND_JOB")),
        Cow::Borrowed(OsStr::new(d.name.as_str())),
    ));
    env.push((
        Cow::Borrowed(OsStr::new("MINICROND_RUN_ID")),
        Cow::Borrowed(OsStr::new(r.id.as_str())),
    ));
    env.push((
        Cow::Borrowed(OsStr::new("MINICROND_TRIGGER")),
        Cow::Borrowed(OsStr::new(r.trigger.as_str())),
    ));
    let attempt_val = if r.attempt == 1 {
        Cow::Borrowed(OsStr::new("1"))
    } else {
        Cow::Owned(OsString::from(r.attempt.to_string()))
    };
    env.push((Cow::Borrowed(OsStr::new("MINICROND_ATTEMPT")), attempt_val));
    Ok(env)
}

/// Parses `KEY=value` lines. Values are bytes, not text: they reach the child
/// exactly as stored in the file.
fn read_env_file(path: &str) -> Result<BTreeMap<OsString, OsString>, String> {
    let mut out = BTreeMap::new();
    if path.is_empty() {
        return Ok(out);
    }
    let f = File::open(path).map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    f.take(MAX_ENV_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    if buf.len() as u64 > MAX_ENV_FILE_BYTES {
        return Err("env_file exceeds 1 MiB".to_string());
    }
    for raw_line in buf.split(|&b| b == b'\n') {
        let line = trim_space(raw_line);
        if line.is_empty() || line[0] == b'#' {
            continue;
        }
        if let Some(eq) = line.iter().position(|&b| b == b'=') {
            out.insert(
                OsString::from_vec(line[..eq].to_vec()),
                OsString::from_vec(line[eq + 1..].to_vec()),
            );
        }
    }
    Ok(out)
}

/// Trims Unicode white space around `line` like Go's `strings.TrimSpace`,
/// keeping bytes that are not valid UTF-8.
fn trim_space(line: &[u8]) -> &[u8] {
    match std::str::from_utf8(line) {
        Ok(text) => text.trim().as_bytes(),
        Err(_) => line.trim_ascii(),
    }
}

fn resolve_secret(ref_str: &str) -> Result<OsString, String> {
    if let Some(name) = ref_str.strip_prefix("env:") {
        return std::env::var_os(name)
            .ok_or_else(|| "required environment variable is unset".to_string());
    }
    if let Some(path) = ref_str.strip_prefix("file:") {
        let f = File::open(path).map_err(|e| e.to_string())?;
        let mut buf = Vec::new();
        f.take(MAX_ENV_FILE_BYTES + 1)
            .read_to_end(&mut buf)
            .map_err(|e| e.to_string())?;
        if buf.len() as u64 > MAX_ENV_FILE_BYTES {
            return Err("secret file exceeds 1 MiB".to_string());
        }
        if buf.last() == Some(&b'\n') {
            buf.pop();
        }
        return Ok(OsString::from_vec(buf));
    }
    Err("invalid secret reference".to_string())
}

// ============================================================================
// Low-Level Process, Pipe, Pidfd, Wait4, Signal & Classification Helpers
// ============================================================================

fn make_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    #[cfg(target_os = "linux")]
    {
        // On Linux, `pipe2(O_CLOEXEC)` creates the read end with no file status
        // flags (access mode is ignored by `F_SETFL`, `O_CLOEXEC` is a separate
        // descriptor flag), so a single `F_SETFL(O_NONBLOCK)` avoids `F_GETFL`.
        if unsafe { libc::fcntl(read_fd.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let flags = unsafe { libc::fcntl(read_fd.as_raw_fd(), libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(read_fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((read_fd, write_fd))
}

enum DrainTurn {
    WouldBlock,
    More,
    Eof,
    Err(String),
}

/// Synchronous leaf helper draining ready bytes from non-blocking pipe `fd`
/// into an uninitialized 16 KiB stack buffer, writing each read through to
/// [`Writer::write_pipe_chunk`] immediately (ADR-8 1B / ADR-21) so the capture
/// step naturally overlaps with bursting child writers before looping to the
/// next `read(2)` (up to `max_chunks`).
///
/// `#[inline(never)]` guarantees the 16 KiB stack buffer is popped before any
/// `.await`, keeping async task state machines small with 0 heap allocations
/// and 0 zero-initialization.
#[inline(never)]
fn drain_pipe_turn(
    fd: RawFd,
    writer: &Writer,
    parser: &mut logstore::PipeParser,
    max_chunks: usize,
) -> (DrainTurn, usize) {
    let mut buf = std::mem::MaybeUninit::<[u8; logstore::PIPE_READ_BUFFER]>::uninit();
    let base_ptr = buf.as_mut_ptr() as *mut u8;
    let mut chunks: usize = 0;

    while chunks < max_chunks {
        // SAFETY: `base_ptr` points to `PIPE_READ_BUFFER` writable bytes inside
        // `buf`; `libc::read` initializes the returned `n` bytes.
        let n = unsafe {
            libc::read(
                fd,
                base_ptr as *mut libc::c_void,
                logstore::PIPE_READ_BUFFER,
            )
        };
        if n > 0 {
            chunks += 1;
            // SAFETY: `libc::read` initialized the first `n` bytes of `buf`.
            let chunk = unsafe { std::slice::from_raw_parts(base_ptr as *const u8, n as usize) };
            if let Err(err) = writer.write_pipe_chunk(parser, chunk, false) {
                parser.flush_pending_on_err(writer);
                return (DrainTurn::Err(err.to_string()), chunks);
            }
        } else if n == 0 {
            if let Err(err) = writer.write_pipe_chunk(parser, &[], true) {
                parser.flush_pending_on_err(writer);
                return (DrainTurn::Err(err.to_string()), chunks);
            }
            return (DrainTurn::Eof, chunks);
        } else {
            let err = io::Error::last_os_error();
            let raw = err.raw_os_error().unwrap_or(0);
            if raw == libc::EINTR {
                continue;
            }
            if raw == libc::EAGAIN || raw == libc::EWOULDBLOCK {
                return (DrainTurn::WouldBlock, chunks);
            }
            parser.flush_pending_on_err(writer);
            return (DrainTurn::Err(err.to_string()), chunks);
        }
    }

    (DrainTurn::More, chunks)
}

struct PipeSlot {
    async_fd: AsyncFd<OwnedFd>,
    parser: logstore::PipeParser,
}

enum PumpAction {
    Close,
    Yield,
    Done,
}

/// What a run tells its log task.
enum LogCmd {
    /// A system line.
    Note(String),
    /// The run is over: read the pipes to EOF, then seal the log.
    Finish,
    /// Stop reading before EOF. `held` when descendants keep the pipes open.
    ClosePipes { held: bool },
    /// Answered at once unless the task is blocked.
    Ask(oneshot::Sender<()>),
}

struct LogCmds {
    rx: mpsc::UnboundedReceiver<LogCmd>,
    finishing: bool,
    closing: bool,
}

impl LogCmds {
    /// Applies a command and returns the system line it asks for. `None` means
    /// that the run dropped its [`RunLog`], so nothing else will come.
    fn apply(&mut self, cmd: Option<LogCmd>) -> Option<String> {
        match cmd {
            Some(LogCmd::Note(msg)) => return Some(msg),
            Some(LogCmd::Finish) => self.finishing = true,
            Some(LogCmd::Ask(answer)) => {
                let _ = answer.send(());
            }
            Some(LogCmd::ClosePipes { held }) => {
                self.closing = true;
                if held {
                    return Some("log pipes still held by descendants; closing".to_string());
                }
            }
            None => {
                self.finishing = true;
                self.closing = true;
            }
        }
        None
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct LogEnd {
    bytes: i64,
    truncated: bool,
}

/// A run's side of its log. All file I/O happens in a [`RunLogTask`] on the log
/// threads (ADR-27); nothing here blocks on the disk or waits without a limit.
struct RunLog {
    logs: Arc<LogStore>,
    writer: Arc<Writer>,
    cmds: mpsc::UnboundedSender<LogCmd>,
    pump_err: Option<oneshot::Receiver<String>>,
    end: oneshot::Receiver<LogEnd>,
    /// Set by `finish`, which the panic path of a run may call again.
    ended: Option<LogEnd>,
    /// Set until `start`.
    task: Option<RunLogTask>,
}

impl RunLog {
    fn new(
        logs: Arc<LogStore>,
        writer: Arc<Writer>,
        #[cfg(test)] system_hook: Option<SystemLogHook>,
    ) -> Self {
        let (cmds_tx, cmds_rx) = mpsc::unbounded_channel();
        let (pump_err_tx, pump_err_rx) = oneshot::channel();
        let (end_tx, end_rx) = oneshot::channel();
        let task = RunLogTask {
            logs: Arc::clone(&logs),
            writer: Arc::clone(&writer),
            cmds: LogCmds {
                rx: cmds_rx,
                finishing: false,
                closing: false,
            },
            pump_err: Some(pump_err_tx),
            errs: Vec::new(),
            failed: false,
            end: end_tx,
            #[cfg(test)]
            system_hook,
        };
        Self {
            logs,
            writer,
            cmds: cmds_tx,
            pump_err: Some(pump_err_rx),
            end: end_rx,
            ended: None,
            task: Some(task),
        }
    }

    /// Creates the log with `first` as its first line, then pumps the child's
    /// pipes into it. The returned channel yields the first pump error.
    fn start(&mut self, first: String, pipes: Option<[OwnedFd; 2]>) -> oneshot::Receiver<String> {
        let task = self.task.take().expect("run log started twice");
        let io = self.logs.io();
        if io.backlog_full() {
            tokio::spawn(task.hold(vec![first], pipes));
        } else {
            io.spawn(task.run(vec![first], pipes));
        }
        self.pump_err.take().expect("run log started twice")
    }

    fn note(&self, message: String) {
        let _ = self.cmds.send(LogCmd::Note(message));
    }

    /// Ends the log and waits until it is sealed. When log storage is too slow
    /// or stalled, the log task is left behind to finish on its own and the run
    /// is reported as truncated.
    async fn finish(&mut self, pgid: i32) -> LogEnd {
        if let Some(end) = self.ended {
            return end;
        }
        let end = self.wait_end(pgid).await;
        self.ended = Some(end);
        end
    }

    async fn wait_end(&mut self, pgid: i32) -> LogEnd {
        if self.task.take().is_some() {
            self.logs.forget(&self.writer);
            return LogEnd::default();
        }
        let io = Arc::clone(self.logs.io());
        let _ = self.cmds.send(LogCmd::Finish);
        let cmds = &self.cmds;
        let ask = |answer| {
            let _ = cmds.send(LogCmd::Ask(answer));
        };
        let mut waited = io.wait(&mut self.end, POST_EXIT_PIPE_DRAIN, ask).await;
        if matches!(waited, Waited::TimedOut) {
            if pgid > 0 {
                kill_group(pgid, libc::SIGKILL);
            }
            let _ = self.cmds.send(LogCmd::ClosePipes { held: true });
            waited = io.wait(&mut self.end, SEAL_TIMEOUT, ask).await;
        }
        let late = match waited {
            Waited::Done(end) => return end,
            Waited::Lost => None,
            Waited::Stalled | Waited::TimedOut => {
                if pgid > 0 {
                    kill_group(pgid, libc::SIGKILL);
                }
                let _ = self.cmds.send(LogCmd::ClosePipes { held: false });
                io.abandon(&mut self.end)
            }
        };
        late.unwrap_or_else(|| {
            log_error!(
                "run log was not finished in time; keeping execution status, marking logs truncated",
                "run" => self.writer.run_id()
            );
            LogEnd {
                bytes: 0,
                truncated: true,
            }
        })
    }
}

/// Owns a run's log file from creation to seal, on the log threads.
struct RunLogTask {
    logs: Arc<LogStore>,
    writer: Arc<Writer>,
    cmds: LogCmds,
    /// Takes the first pump error, for the run to act on.
    pump_err: Option<oneshot::Sender<String>>,
    /// Pump errors that the run did not take.
    errs: Vec<String>,
    failed: bool,
    end: oneshot::Sender<LogEnd>,
    #[cfg(test)]
    system_hook: Option<SystemLogHook>,
}

impl RunLogTask {
    /// Waits out a stall that already has a full backlog, on the main runtime.
    /// The output stays in the pipes meanwhile. A run that ends first loses it.
    async fn hold(mut self, mut notes: Vec<String>, pipes: Option<[OwnedFd; 2]>) {
        let io = Arc::clone(self.logs.io());
        loop {
            tokio::select! {
                biased;
                cmd = self.cmds.rx.recv() => {
                    notes.extend(self.cmds.apply(cmd));
                    if self.cmds.finishing {
                        log_error!(
                            "log storage stayed stalled; run finished with no log",
                            "run" => self.writer.run_id()
                        );
                        self.logs.forget(&self.writer);
                        let _ = self.end.send(LogEnd { bytes: 0, truncated: true });
                        return;
                    }
                }
                _ = io.recovered() => break,
            }
        }
        io.spawn(self.run(notes, pipes));
    }

    async fn run(mut self, notes: Vec<String>, pipes: Option<[OwnedFd; 2]>) {
        let pumped = CatchUnwindFuture(AssertUnwindSafe(async {
            self.writer.start();
            for msg in &notes {
                self.note(msg);
            }
            if let Some(pipes) = pipes {
                self.pump(pipes).await;
            }
        }))
        .await;
        if let Err(panic_msg) = pumped {
            self.pump_failed(format!("panic: {panic_msg}"));
        }
        for err in std::mem::take(&mut self.errs) {
            log_error!("run log pump failed", "run" => self.writer.run_id(), "error" => &err);
            self.note(&format!("log pump error: {err}"));
        }
        while !self.cmds.finishing {
            let cmd = self.cmds.rx.recv().await;
            if let Some(msg) = self.cmds.apply(cmd) {
                self.note(&msg);
            }
        }

        let (bytes, mut truncated) = self.writer.stats();
        truncated |= self.failed;
        let sealed = fault::call(|| self.logs.seal(self.writer.run_id()));
        let seal_err = match sealed {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(err.to_string()),
            Err(panic_err) => Some(panic_err.to_string()),
        };
        if let Some(err) = seal_err {
            // ADR-8 2A: log-storage failure never changes execution status.
            log_error!(
                "finalizing run logs failed; keeping execution status, marking logs truncated",
                "run" => self.writer.run_id(),
                "error" => err
            );
            truncated = true;
        }
        if self.end.send(LogEnd { bytes, truncated }).is_err() {
            self.logs.io().unstuck();
        }
    }

    fn note(&self, message: &str) {
        #[cfg(test)]
        if let Some(hook) = &self.system_hook {
            hook(&self.writer, self.writer.run_id(), message);
            return;
        }
        write_system(&self.writer, self.writer.run_id(), message);
    }

    /// Hands the first error to the run while it is still listening, which
    /// makes it stop the process.
    fn pump_failed(&mut self, err: String) {
        self.failed = true;
        let unsent = match self.pump_err.take() {
            Some(tx) => tx.send(err).err(),
            None => Some(err),
        };
        self.errs.extend(unsent);
    }

    /// Pumps both pipes, multiplexing them and the run's commands via a single
    /// `poll_fn` without per-read future churn.
    async fn pump(&mut self, pipes: [OwnedFd; 2]) {
        let mut slots: [Option<PipeSlot>; 2] = [None, None];
        for (idx, fd) in pipes.into_iter().enumerate() {
            let stream = [logstore::STDOUT, logstore::STDERR][idx];
            let mut parser = self.writer.new_pipe_parser(stream);
            // SAFETY: `fd` is an owned, non-blocking pipe file descriptor
            // valid for the entire lifetime of `AsyncFd`.
            match unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) } {
                Ok(async_fd) => {
                    slots[idx] = Some(PipeSlot { async_fd, parser });
                }
                Err(e) => {
                    parser.flush_pending_on_err(&self.writer);
                    self.pump_failed(format!("async pipe register: {e}"));
                }
            }
        }

        let mut next_first: usize = 0;
        while slots[0].is_some() || slots[1].is_some() {
            let action = std::future::poll_fn(|cx| {
                // Commands first: notes keep their place between output lines.
                while !self.cmds.closing {
                    let Poll::Ready(cmd) = self.cmds.rx.poll_recv(cx) else {
                        break;
                    };
                    if let Some(msg) = self.cmds.apply(cmd) {
                        self.note(&msg);
                    }
                }
                if self.cmds.closing {
                    return Poll::Ready(PumpAction::Close);
                }

                let mut turns: usize = 0;
                while turns < MAX_PIPE_CHUNKS_PER_TURN {
                    let mut progressed = false;
                    let first = next_first;
                    next_first ^= 1;

                    for offset in 0..2 {
                        if turns >= MAX_PIPE_CHUNKS_PER_TURN {
                            break;
                        }
                        let idx = first ^ offset;
                        let Some(slot) = slots[idx].as_mut() else {
                            continue;
                        };
                        match slot.async_fd.poll_read_ready(cx) {
                            Poll::Pending => continue,
                            Poll::Ready(Err(e)) => {
                                slot.parser.flush_pending_on_err(&self.writer);
                                slots[idx] = None;
                                self.pump_failed(e.to_string());
                                progressed = true;
                            }
                            Poll::Ready(Ok(mut guard)) => {
                                let fd = guard.get_inner().as_raw_fd();
                                let budget = MAX_PIPE_CHUNKS_PER_TURN - turns;
                                let (outcome, chunks) =
                                    drain_pipe_turn(fd, &self.writer, &mut slot.parser, budget);
                                turns += chunks;
                                match outcome {
                                    DrainTurn::WouldBlock => {
                                        guard.clear_ready();
                                        drop(guard);
                                        // Re-poll so `cx.waker()` is registered with
                                        // Tokio's `ScheduledIo` (or catches a racing edge).
                                        if let Poll::Ready(ready_res) =
                                            slot.async_fd.poll_read_ready(cx)
                                        {
                                            match ready_res {
                                                Ok(mut g2) => {
                                                    g2.retain_ready();
                                                    turns += 1;
                                                    progressed = true;
                                                }
                                                Err(e) => {
                                                    slot.parser.flush_pending_on_err(&self.writer);
                                                    slots[idx] = None;
                                                    self.pump_failed(e.to_string());
                                                    progressed = true;
                                                }
                                            }
                                        }
                                    }
                                    DrainTurn::More => {
                                        guard.retain_ready();
                                        progressed = true;
                                    }
                                    DrainTurn::Eof => {
                                        drop(guard);
                                        slots[idx] = None;
                                        progressed = true;
                                    }
                                    DrainTurn::Err(e) => {
                                        drop(guard);
                                        slots[idx] = None;
                                        self.pump_failed(e);
                                        progressed = true;
                                    }
                                }
                            }
                        }
                    }

                    if slots[0].is_none() && slots[1].is_none() {
                        return Poll::Ready(PumpAction::Done);
                    }
                    if !progressed {
                        return Poll::Pending;
                    }
                }

                Poll::Ready(PumpAction::Yield)
            })
            .await;

            match action {
                PumpAction::Close => {
                    // Reads directly: after a stall, output can be waiting that
                    // the I/O driver has not reported yet.
                    for slot in slots.iter_mut().flatten() {
                        let fd = slot.async_fd.get_ref().as_raw_fd();
                        let (last, _) = drain_pipe_turn(
                            fd,
                            &self.writer,
                            &mut slot.parser,
                            CLOSE_DRAIN_CHUNKS,
                        );
                        if let DrainTurn::Err(e) = last {
                            self.pump_failed(e);
                        } else if !matches!(last, DrainTurn::Eof) {
                            slot.parser.flush_pending_on_err(&self.writer);
                        }
                    }
                    return;
                }
                PumpAction::Done => return,
                PumpAction::Yield => tokio::task::yield_now().await,
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ExitResult {
    status: libc::c_int,
    usage: Option<ResourceUsage>,
}

fn open_pidfd(pid: i32) -> Option<OwnedFd> {
    #[cfg(target_os = "linux")]
    {
        // No `PIDFD_NONBLOCK`: it needs Linux 5.10 while pidfds exist since 5.3,
        // and it only affects `waitid(P_PIDFD)`. Here the descriptor is polled
        // for readiness and the child is reaped with `wait4(WNOHANG)`.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_pidfd_open,
                pid as libc::c_int,
                0 as libc::c_uint,
            )
        };
        if fd >= 0 {
            return Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        }
    }
    None
}

/// Inline, cancel-safe child-exit waiter using Linux `pidfd` + `AsyncFd` and
/// direct `wait4(WNOHANG, rusage)` reaping (eliminating both the wrapper task
/// and `waitid` syscalls).
enum ChildWaiter<'a> {
    Ready(Option<Result<ExitResult, io::Error>>),
    #[cfg(target_os = "linux")]
    Pidfd {
        pid: i32,
        async_fd: AsyncFd<OwnedFd>,
        reaped: &'a AtomicBool,
    },
    Blocking {
        exit: oneshot::Receiver<Result<ExitResult, io::Error>>,
        _marker: std::marker::PhantomData<&'a AtomicBool>,
    },
}

impl<'a> ChildWaiter<'a> {
    fn new(pid: i32, reaped: &'a AtomicBool) -> Self {
        // Fast path: if a fast child has already exited by the time we start
        // waiting, reap immediately and skip `pidfd_open` + `epoll_ctl`.
        match try_reap_wait4(pid) {
            Ok(Some(exit)) => {
                reaped.store(true, Ordering::Release);
                return ChildWaiter::Ready(Some(Ok(exit)));
            }
            Err(err) => {
                reaped.store(true, Ordering::Release);
                return ChildWaiter::Ready(Some(Err(err)));
            }
            Ok(None) => {}
        }

        #[cfg(target_os = "linux")]
        if let Some(fd) = open_pidfd(pid) {
            // SAFETY: `fd` is an owned pidfd valid for the entire lifetime of
            // `AsyncFd`, and it is only polled, never read.
            if let Ok(async_fd) = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }
            {
                return ChildWaiter::Pidfd {
                    pid,
                    async_fd,
                    reaped,
                };
            }
        }

        ChildWaiter::on_thread(pid, reaped)
    }

    /// Fallback without a usable pidfd: a blocking `wait4` owns reaping `pid`,
    /// so mark `reaped` to prevent panic cleanup from double-waiting on `pid`.
    fn on_thread(pid: i32, reaped: &'a AtomicBool) -> Self {
        reaped.store(true, Ordering::Release);
        let (tx, rx) = oneshot::channel();
        // Not `spawn_blocking`: this lasts as long as the child, and a few such
        // waits would fill the runtime's small blocking pool and stall every
        // database call.
        let thread = std::thread::Builder::new()
            .name("child-wait".to_string())
            .stack_size(128 << 10)
            .spawn(move || {
                let _ = tx.send(reap_wait4(pid));
            });
        let exit = match thread {
            Ok(_) => rx,
            Err(_) => {
                let (tx, rx) = oneshot::channel();
                tokio::task::spawn_blocking(move || {
                    let _ = tx.send(reap_wait4(pid));
                });
                rx
            }
        };
        ChildWaiter::Blocking {
            exit,
            _marker: std::marker::PhantomData,
        }
    }

    async fn wait(&mut self) -> Result<ExitResult, io::Error> {
        match self {
            ChildWaiter::Ready(res) => res
                .take()
                .unwrap_or_else(|| Err(io::Error::other("child already reaped"))),
            #[cfg(target_os = "linux")]
            ChildWaiter::Pidfd {
                pid,
                async_fd,
                reaped,
            } => {
                let pid = *pid;
                std::future::poll_fn(|cx| loop {
                    let mut guard = match async_fd.poll_read_ready(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(g)) => g,
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    };
                    match try_reap_wait4(pid) {
                        Ok(Some(exit)) => {
                            reaped.store(true, Ordering::Release);
                            return Poll::Ready(Ok(exit));
                        }
                        Ok(None) => {
                            guard.clear_ready();
                            drop(guard);
                        }
                        Err(e) => {
                            reaped.store(true, Ordering::Release);
                            return Poll::Ready(Err(e));
                        }
                    }
                })
                .await
            }
            ChildWaiter::Blocking { exit, .. } => exit
                .await
                .map_err(|_| io::Error::other("wait4 thread failed"))?,
        }
    }
}

#[allow(clippy::unnecessary_cast)]
fn rusage_to_resource_usage(rusage: &libc::rusage) -> ResourceUsage {
    let user_cpu_us = (rusage.ru_utime.tv_sec as i64)
        .saturating_mul(1_000_000)
        .saturating_add(rusage.ru_utime.tv_usec as i64);
    let system_cpu_us = (rusage.ru_stime.tv_sec as i64)
        .saturating_mul(1_000_000)
        .saturating_add(rusage.ru_stime.tv_usec as i64);
    let peak_rss_bytes = if cfg!(target_os = "linux") {
        (rusage.ru_maxrss as i64).saturating_mul(1024)
    } else {
        rusage.ru_maxrss as i64
    };
    ResourceUsage {
        user_cpu_us,
        system_cpu_us,
        peak_rss_bytes,
    }
}

fn try_reap_wait4(pid: i32) -> Result<Option<ExitResult>, io::Error> {
    let mut status: libc::c_int = 0;
    let mut rusage: libc::rusage = unsafe { std::mem::zeroed() };
    loop {
        let rc = unsafe { libc::wait4(pid, &mut status, libc::WNOHANG, &mut rusage) };
        if rc > 0 {
            return Ok(Some(ExitResult {
                status,
                usage: Some(rusage_to_resource_usage(&rusage)),
            }));
        }
        if rc == 0 {
            return Ok(None);
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(err);
    }
}

fn reap_wait4(pid: i32) -> Result<ExitResult, io::Error> {
    let mut status: libc::c_int = 0;
    let mut rusage: libc::rusage = unsafe { std::mem::zeroed() };
    loop {
        let rc = unsafe { libc::wait4(pid, &mut status, 0, &mut rusage) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(err);
        }
        return Ok(ExitResult {
            status,
            usage: Some(rusage_to_resource_usage(&rusage)),
        });
    }
}

async fn stop_group(
    pgid: i32,
    grace_secs: i64,
    stop_signal: &str,
    waiter: &mut ChildWaiter<'_>,
    force: &CancellationToken,
) -> Result<ExitResult, io::Error> {
    let grace = if grace_secs > 0 {
        Duration::from_secs(grace_secs as u64)
    } else {
        Duration::ZERO
    };
    if grace.is_zero() {
        kill_group(pgid, libc::SIGKILL);
        return waiter.wait().await;
    }

    kill_group(pgid, parse_signal(stop_signal));
    let deadline = tokio::time::Instant::now() + grace;
    let grace_sleep = tokio::time::sleep_until(deadline);
    tokio::pin!(grace_sleep);

    // Wait for leader exit, force-kill, or grace expiry.
    let leader_res = tokio::select! {
        res = waiter.wait() => res,
        _ = force.cancelled() => {
            kill_group(pgid, libc::SIGKILL);
            return waiter.wait().await;
        }
        _ = &mut grace_sleep => {
            kill_group(pgid, libc::SIGKILL);
            return waiter.wait().await;
        }
    };

    if !group_alive(pgid) {
        return leader_res;
    }

    // Leader exited, but descendants remain in the process group: poll every
    // 25 ms (`kill(-pgid, 0)` every tick, zombie-aware procfs scan every 8th
    // tick = 200 ms) until gone, forced, or grace expires.
    let mut ticker = tokio::time::interval(Duration::from_millis(25));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // consume immediate first tick
    let mut ticks: u64 = 0;

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                ticks += 1;
                if !group_signalable(pgid) || (ticks % 8 == 0 && !group_alive(pgid)) {
                    return leader_res;
                }
            }
            _ = force.cancelled() => {
                kill_group(pgid, libc::SIGKILL);
                return leader_res;
            }
            _ = &mut grace_sleep => {
                kill_group(pgid, libc::SIGKILL);
                return leader_res;
            }
        }
    }
}

/// Reports whether the process group has a non-zombie member that can still run.
fn group_alive(pgid: i32) -> bool {
    if !group_signalable(pgid) {
        return false;
    }
    if !cfg!(target_os = "linux") {
        return true;
    }
    group_has_live_member(pgid)
}

fn group_signalable(pgid: i32) -> bool {
    if pgid <= 0 {
        return false;
    }
    let rc = unsafe { libc::kill(-pgid, 0) };
    if rc == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn group_has_live_member(pgid: i32) -> bool {
    let Ok(entries) = fs::read_dir("/proc") else {
        return true;
    };
    let want = pgid.to_string();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if !name_str
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_digit())
        {
            continue;
        }
        // The process name in this file can be any bytes, so it is not read as
        // UTF-8: an unreadable entry would count as a process that is gone.
        let Ok(stat) = fs::read(format!("/proc/{name_str}/stat")) else {
            continue;
        };
        let stat = String::from_utf8_lossy(&stat);
        let Some((_, rest)) = stat.rsplit_once(')') else {
            continue;
        };
        let mut fields = rest.split_whitespace();
        let Some(state) = fields.next() else {
            continue;
        };
        let Some(_ppid) = fields.next() else {
            continue;
        };
        let Some(pgrp) = fields.next() else {
            continue;
        };
        if pgrp != want {
            continue;
        }
        if state != "Z" && state != "X" {
            return true;
        }
    }
    false
}

fn kill_group(pgid: i32, sig: libc::c_int) {
    if pgid <= 0 {
        log_error!(
            "refusing invalid process group signal",
            "pgid" => pgid,
            "signal" => sig
        );
        return;
    }
    let rc = unsafe { libc::kill(-pgid, sig) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::ESRCH) {
            log_error!(
                "signaling process group failed",
                "pgid" => pgid,
                "signal" => sig,
                "error" => &err
            );
        }
    }
}

fn parse_signal(v: &str) -> libc::c_int {
    match v.strip_prefix("SIG").unwrap_or(v) {
        "INT" => libc::SIGINT,
        "HUP" => libc::SIGHUP,
        "QUIT" => libc::SIGQUIT,
        "USR1" => libc::SIGUSR1,
        "USR2" => libc::SIGUSR2,
        "KILL" => libc::SIGKILL,
        _ => libc::SIGTERM,
    }
}

/// Formats a Linux signal number identically to Go's `syscall.Signal.String()`.
fn go_signal_name(sig: libc::c_int) -> String {
    match sig {
        libc::SIGHUP => "hangup".to_string(),
        libc::SIGINT => "interrupt".to_string(),
        libc::SIGQUIT => "quit".to_string(),
        libc::SIGILL => "illegal instruction".to_string(),
        libc::SIGTRAP => "trace/breakpoint trap".to_string(),
        libc::SIGABRT => "aborted".to_string(),
        libc::SIGBUS => "bus error".to_string(),
        libc::SIGFPE => "floating point exception".to_string(),
        libc::SIGKILL => "killed".to_string(),
        libc::SIGUSR1 => "user defined signal 1".to_string(),
        libc::SIGSEGV => "segmentation fault".to_string(),
        libc::SIGUSR2 => "user defined signal 2".to_string(),
        libc::SIGPIPE => "broken pipe".to_string(),
        libc::SIGALRM => "alarm clock".to_string(),
        libc::SIGTERM => "terminated".to_string(),
        #[cfg(target_os = "linux")]
        libc::SIGSTKFLT => "stack fault".to_string(),
        libc::SIGCHLD => "child exited".to_string(),
        libc::SIGCONT => "continued".to_string(),
        libc::SIGSTOP => "stopped (signal)".to_string(),
        libc::SIGTSTP => "stopped".to_string(),
        libc::SIGTTIN => "stopped (tty input)".to_string(),
        libc::SIGTTOU => "stopped (tty output)".to_string(),
        libc::SIGURG => "urgent I/O condition".to_string(),
        libc::SIGXCPU => "CPU time limit exceeded".to_string(),
        libc::SIGXFSZ => "file size limit exceeded".to_string(),
        libc::SIGVTALRM => "virtual timer expired".to_string(),
        libc::SIGPROF => "profiling timer expired".to_string(),
        libc::SIGWINCH => "window changed".to_string(),
        libc::SIGIO => "I/O possible".to_string(),
        #[cfg(target_os = "linux")]
        libc::SIGPWR => "power failure".to_string(),
        libc::SIGSYS => "bad system call".to_string(),
        other => format!("signal {other}"),
    }
}

/// Classifies a reaped process exit into `(status, end_reason, exit_code, signal)`,
/// preserving Go's exact precedence rules:
/// `start_err` -> `timeout` beats exit 0 -> `stopped` beats exit 0 ->
/// `success_codes` -> signaled -> `exit_nonzero`.
fn classify(
    wait_res: &Result<ExitResult, io::Error>,
    cause: Option<RunCause>,
    success: &[i32],
) -> (String, String, Option<i32>, String) {
    let Ok(exit) = wait_res else {
        return (
            "failed".to_string(),
            "start_error".to_string(),
            None,
            String::new(),
        );
    };

    let (code, signal) = if libc::WIFEXITED(exit.status) {
        (libc::WEXITSTATUS(exit.status), String::new())
    } else if libc::WIFSIGNALED(exit.status) {
        (-1, go_signal_name(libc::WTERMSIG(exit.status)))
    } else {
        (-1, String::new())
    };

    if cause == Some(RunCause::Timeout) {
        return ("timeout".to_string(), "timeout".to_string(), Some(code), signal);
    }
    if cause.is_some() {
        return (
            "stopped".to_string(),
            "stop_signal".to_string(),
            Some(code),
            signal,
        );
    }
    if success.contains(&code) {
        return ("succeeded".to_string(), "exit".to_string(), Some(code), signal);
    }
    if !signal.is_empty() {
        return ("failed".to_string(), "signal".to_string(), Some(code), signal);
    }
    (
        "failed".to_string(),
        "exit_nonzero".to_string(),
        Some(code),
        String::new(),
    )
}

fn kernel_boot_id() -> String {
    if !cfg!(target_os = "linux") {
        return String::new();
    }
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn write_system(w: &Writer, run_id: &str, message: &str) {
    if let Err(err) = w.write(logstore::SYSTEM, message.as_bytes(), 0) {
        if !err.is_no_chunk() {
            log_error!(
                "writing run system log failed",
                "run" => run_id,
                "error" => &err
            );
        }
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite;
    use std::sync::atomic::AtomicUsize;

    fn test_service(
        max_concurrent: usize,
        queue_opt: QueueOptions,
    ) -> (tempfile::TempDir, Arc<Store>, Arc<LogStore>, Arc<Service>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let st = Store::open(dir.path(), sqlite::Options::default()).expect("open store");
        let logs = LogStore::new(dir.path().join("logs")).expect("open logstore");
        let svc = Service::new(
            Arc::clone(&st),
            Arc::clone(&logs),
            max_concurrent,
            256 << 10,
            None,
            queue_opt,
        );
        (dir, st, logs, svc)
    }

    fn put_def(st: &Store, mut d: Definition) -> (Definition, String) {
        if d.kind.is_empty() {
            d.kind = model::KIND_JOB.to_string();
        }
        if d.shell.is_empty() && d.argv.as_ref().is_none_or(Vec::is_empty) {
            d.shell = "/bin/sh".to_string();
        }
        if d.timezone.is_empty() {
            d.timezone = "UTC".to_string();
        }
        if d.env_base.is_empty() {
            d.env_base = "clean".to_string();
        }
        if d.success_codes.is_none() {
            d.success_codes = Some(vec![0]);
        }
        let name = d.name.clone();
        st.put_definition(d, 0, "test").expect("put_definition");
        st.definition(&name).expect("read definition")
    }

    async fn eventually(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        pred()
    }

    #[test]
    fn test_resolve_log_max() {
        assert_eq!(resolve_log_max(0), 100 << 20);
        assert_eq!(resolve_log_max(10), 10 << 20);
        assert_eq!(resolve_log_max(1 << 20), 1i64 << 40);
    }

    #[test]
    fn test_queue_options_defaults() {
        let d = QueueOptions::default().with_defaults();
        assert!(!d.disabled);
        assert_eq!(d.max_items, 100);
        assert_eq!(d.max_per_job, 25);
        assert_eq!(d.max_bytes, 256 << 10);
        assert_eq!(d.max_age, Duration::from_secs(900));
        assert_eq!(d.drain_rate, 5);
        assert_eq!(d.max_pending_retries, 500);
        assert_eq!(d.max_finalizers, 1024);

        let small = QueueOptions {
            max_items: 10,
            ..Default::default()
        }
        .with_defaults();
        assert_eq!(small.max_per_job, 10);
    }

    #[tokio::test]
    async fn test_execution_frame_ordering_and_rusage() {
        let (_dir, st, logs, svc) = test_service(4, QueueOptions::default());
        let (finished_tx, mut finished_rx) = tokio::sync::mpsc::unbounded_channel::<Run>();
        svc.set_on_finished(Arc::new(move |r, _| {
            let _ = finished_tx.send(r.clone());
        }));

        let (def, hash) = put_def(
            &st,
            Definition {
                name: "order-rusage".into(),
                command: "echo out; echo err >&2; i=0; while [ $i -lt 5000 ]; do i=$((i+1)); done"
                    .into(),
                ..Default::default()
            },
        );

        let r = svc
            .trigger(def, hash, "manual", None)
            .await
            .expect("trigger");
        svc.wait_run(&r.id).await;

        let stored = st.run(&r.id).expect("read run");
        assert_eq!(stored.status, "succeeded");
        assert_eq!(stored.end_reason, "exit");
        assert_eq!(stored.exit_code, Some(0));
        assert!(stored.pid > 0);
        assert_eq!(stored.pgid, stored.pid);
        assert!(!stored.process_start_id.is_empty());
        assert!(stored.started_at.is_some());
        assert!(stored.ended_at.is_some());

        let usage = stored.resource_usage.expect("rusage");
        assert!(usage.peak_rss_bytes > 0, "usage={usage:?}");
        assert!(
            usage.user_cpu_us + usage.system_cpu_us > 0,
            "usage={usage:?}"
        );

        let cb_run = finished_rx.recv().await.expect("callback run");
        assert_eq!(cb_run.id, stored.id);
        assert_eq!(cb_run.resource_usage, stored.resource_usage);

        let frames = logs.read(&r.id, 0, 100, None).expect("read logs");
        assert_eq!(frames.len(), 3, "frames={frames:?}");
        assert_eq!(frames[0].stream, logstore::SYSTEM);
        assert!(
            String::from_utf8_lossy(&frames[0].payload).starts_with("process started as "),
            "first frame={:?}",
            frames[0]
        );
        let mut saw_out = false;
        let mut saw_err = false;
        for f in &frames[1..] {
            if f.stream == logstore::STDOUT && f.payload == b"out" {
                saw_out = true;
            }
            if f.stream == logstore::STDERR && f.payload == b"err" {
                saw_err = true;
            }
        }
        assert!(saw_out && saw_err, "frames={frames:?}");

        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    /// Runs `test` on its own runtime thread, so that a frozen runtime fails the
    /// test instead of hanging it.
    fn on_runtime<F: Future<Output = ()>>(multi: bool, test: impl FnOnce() -> F + Send + 'static) {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut builder = if multi {
                tokio::runtime::Builder::new_multi_thread()
            } else {
                tokio::runtime::Builder::new_current_thread()
            };
            let rt = builder.enable_all().max_blocking_threads(6).build().unwrap();
            let res = std::panic::catch_unwind(AssertUnwindSafe(|| rt.block_on(test())));
            rt.shutdown_timeout(Duration::from_secs(1));
            let _ = tx.send(res);
        });
        match rx.recv_timeout(Duration::from_secs(40)) {
            Ok(Ok(())) => {}
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(_) => panic!("the runtime froze"),
        }
    }

    /// A pipe whose write end blocks, like a stalled disk, until the read end is
    /// dropped (the write then fails).
    fn full_pipe() -> (OwnedFd, OwnedFd) {
        let (read_fd, write_fd) = make_pipe().unwrap();
        let fd = write_fd.as_raw_fd();
        let page = [0u8; 4096];
        unsafe {
            libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK);
            while libc::write(fd, page.as_ptr().cast(), page.len()) > 0 {}
            while libc::write(fd, page.as_ptr().cast(), 1) > 0 {}
            libc::fcntl(fd, libc::F_SETFL, 0);
        }
        (read_fd, write_fd)
    }

    /// Makes the run's next log write block until the returned pipe end is
    /// dropped.
    async fn stall_log(logs: &LogStore, run_id: &str) -> OwnedFd {
        let (read_fd, write_fd) = full_pipe();
        let mut file = Some(File::from(write_fd));
        assert!(
            eventually(Duration::from_secs(5), || {
                let w = logs.active(run_id).expect("active writer");
                w.sequence() > 0 && w.replace_file(file.take().unwrap())
            })
            .await
        );
        // `quick_log_io` has one thread: nothing else runs there now.
        assert!(
            eventually(Duration::from_secs(5), || {
                let sign = logs.io().spawn(async {});
                std::thread::sleep(Duration::from_millis(20));
                !sign.is_finished()
            })
            .await,
            "the log thread is not blocked"
        );
        read_fd
    }

    fn quick_log_io() -> Arc<crate::logio::LogIo> {
        crate::logio::LogIo::with(1, Duration::from_millis(100), Duration::from_millis(200))
    }

    fn sh(name: &str, command: &str) -> Definition {
        Definition {
            name: name.into(),
            command: command.into(),
            grace: 1,
            stop_signal: "SIGTERM".into(),
            ..Default::default()
        }
    }

    async fn run_on_a_stalled_log_disk() {
        let (_dir, st, logs, svc) = test_service(8, QueueOptions::default());
        logs.set_io(quick_log_io());
        let (def, hash) = put_def(&st, sh("chatty", "while :; do echo x; sleep 0.02; done"));
        let chatty = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        let stall = stall_log(&logs, &chatty.id).await;

        // Timers keep time.
        let start = Instant::now();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());

        // A live viewer's checks do not wait for the writer.
        assert!(logs.active(&chatty.id).expect("active").sequence() > 0);

        // New runs start, finish and keep their result.
        let start = Instant::now();
        let (def, hash) = put_def(&st, sh("quick", "echo hi; exit 0"));
        let quick = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&quick.id).await;
        let got = st.run(&quick.id).unwrap();
        assert_eq!((got.status.as_str(), got.exit_code), ("succeeded", Some(0)));
        assert!(got.log_truncated);

        // Timeouts and stops are on time.
        let (def, hash) = put_def(
            &st,
            Definition {
                timeout: 1,
                ..sh("slow", "sleep 60")
            },
        );
        let slow = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&slow.id).await;
        assert_eq!(st.run(&slow.id).unwrap().status, "timeout");
        svc.stop(&chatty.id).await.expect("stop");
        svc.wait_run(&chatty.id).await;
        assert_eq!(st.run(&chatty.id).unwrap().status, "stopped");
        assert!(start.elapsed() < Duration::from_secs(8), "{:?}", start.elapsed());

        // The disk comes back: logs left behind are completed and sealed.
        drop(stall);
        assert!(
            eventually(Duration::from_secs(5), || {
                [&chatty.id, &quick.id, &slow.id]
                    .iter()
                    .all(|id| logs.active(id).is_none())
            })
            .await,
            "logs were not sealed after the stall"
        );
        assert_eq!(log_lines(&logs, &quick.id)[1..], ["hi"]);
        assert_eq!(log_lines(&logs, &slow.id)[1..], ["timeout reached, stopping"]);

        let (def, hash) = put_def(&st, sh("after", "echo back"));
        let after = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&after.id).await;
        assert!(!st.run(&after.id).unwrap().log_truncated);
        assert_eq!(log_lines(&logs, &after.id)[1..], ["back"]);
        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    fn log_lines(logs: &LogStore, run_id: &str) -> Vec<String> {
        let frames = logs.read(run_id, 0, 100, None).expect("read logs");
        frames
            .iter()
            .map(|f| String::from_utf8_lossy(&f.payload).into_owned())
            .collect()
    }

    #[test]
    fn test_stalled_log_disk_does_not_stop_execution() {
        on_runtime(true, run_on_a_stalled_log_disk);
    }

    #[test]
    fn test_stalled_log_disk_does_not_stop_execution_on_one_cpu() {
        on_runtime(false, run_on_a_stalled_log_disk);
    }

    #[test]
    fn test_shutdown_ends_during_a_log_stall() {
        on_runtime(true, || async {
            let (_dir, st, logs, svc) = test_service(8, QueueOptions::default());
            logs.set_io(quick_log_io());
            let (def, hash) = put_def(&st, sh("chatty", "while :; do echo x; sleep 0.02; done"));
            let run = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            let _stall = stall_log(&logs, &run.id).await;
            let start = Instant::now();
            svc.shutdown(Duration::from_secs(10)).await.expect("shutdown");
            assert!(start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
        });
    }

    #[test]
    fn test_one_stuck_log_leaves_the_others_alone() {
        on_runtime(true, || async {
            let (_dir, st, logs, svc) = test_service(8, QueueOptions::default());
            let (wait, ask) = (Duration::from_millis(100), Duration::from_millis(200));
            logs.set_io(crate::logio::LogIo::with(2, wait, ask));
            let (def, hash) = put_def(&st, sh("chatty", "while :; do echo x; sleep 0.02; done"));
            let stuck = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            let (read_fd, write_fd) = full_pipe();
            let w = logs.active(&stuck.id).expect("active");
            assert!(eventually(Duration::from_secs(5), || w.sequence() > 0).await);
            assert!(w.replace_file(File::from(write_fd)));
            tokio::time::sleep(Duration::from_millis(100)).await;

            let (def, hash) = put_def(&st, sh("other", "echo fine"));
            let other = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            svc.wait_run(&other.id).await;
            assert!(!st.run(&other.id).unwrap().log_truncated);
            assert_eq!(log_lines(&logs, &other.id)[1..], ["fine"]);

            // Gives up on its own log well before the drain limit.
            let start = Instant::now();
            svc.stop(&stuck.id).await.expect("stop");
            svc.wait_run(&stuck.id).await;
            assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
            assert!(st.run(&stuck.id).unwrap().log_truncated);
            assert!(!logs.io().is_stalled());
            drop(read_fd);
            svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
        });
    }

    #[test]
    fn test_long_log_stall_holds_new_logs_back() {
        on_runtime(true, || async {
            let (_dir, st, logs, svc) = test_service(8, QueueOptions::default());
            logs.set_io(quick_log_io());
            let (def, hash) = put_def(&st, sh("chatty", "while :; do echo x; sleep 0.02; done"));
            let chatty = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            let stall = stall_log(&logs, &chatty.id).await;
            svc.stop(&chatty.id).await.expect("stop");
            svc.wait_run(&chatty.id).await;
            assert!(logs.io().is_stalled());
            logs.io().fill_backlog();

            // Leaves nothing behind when it ends before the disk is back.
            let (def, hash) = put_def(&st, sh("lost", "echo lost"));
            let lost = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            svc.wait_run(&lost.id).await;
            let got = st.run(&lost.id).unwrap();
            assert_eq!((got.status.as_str(), got.log_truncated), ("succeeded", true));
            assert!(logs.active(&lost.id).is_none());

            // Gets its whole log when it is still running then.
            let (def, hash) = put_def(&st, sh("kept", "echo early; sleep 1; echo late"));
            let kept = svc.trigger(def, hash, "manual", None).await.expect("trigger");
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(stall);
            svc.wait_run(&kept.id).await;
            assert!(!st.run(&kept.id).unwrap().log_truncated);
            assert_eq!(log_lines(&logs, &kept.id)[1..], ["early", "late"]);
            svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
        });
    }

    #[tokio::test]
    async fn test_stalled_startup_line_does_not_hold_the_run() {
        let (_dir, st, logs, svc) = test_service(2, QueueOptions::default());
        logs.set_io(quick_log_io());
        let (unblock, blocked) = std::sync::mpsc::channel::<()>();
        let blocked = std::sync::Mutex::new(blocked);
        *svc.system_log_hook.lock() = Some(Arc::new(move |_w, _id, _msg| {
            let _ = blocked.lock().unwrap().recv();
        }));
        let (def, hash) = put_def(&st, sh("stalled-start", "echo out; echo err >&2"));
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&r.id).await;
        let got = st.run(&r.id).expect("read run");
        assert_eq!((got.status.as_str(), got.log_truncated), ("succeeded", true));

        // The output waited in the pipes and is stored once the line gets through.
        drop(unblock);
        assert!(eventually(Duration::from_secs(5), || logs.active(&r.id).is_none()).await);
        let mut lines = log_lines(&logs, &r.id);
        lines.sort();
        assert_eq!(lines, ["err", "out"]);
        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_run_log_can_be_finished_twice() {
        let (_dir, _st, logs, _svc) = test_service(2, QueueOptions::default());
        let open = |id: &str| {
            let w = logs.open_deferred(id, "j", model::KIND_JOB, WriterOptions::default());
            RunLog::new(Arc::clone(&logs), w, None)
        };
        let mut log = open("twice");
        log.start("line".to_string(), None);
        let end = log.finish(0).await;
        assert!(end.bytes > 0 && !end.truncated, "{end:?}");
        assert_eq!(log.finish(0).await, end);
        assert_eq!(log_lines(&logs, "twice"), ["line"]);

        // A run that never got to its log leaves nothing registered.
        let mut unused = open("unused");
        assert_eq!(unused.finish(0).await, LogEnd::default());
        assert!(logs.active("unused").is_none());
    }

    #[tokio::test]
    async fn test_pipes_held_by_a_descendant_are_closed() {
        let (dir, st, logs, svc) = test_service(2, QueueOptions::default());
        let pid_file = dir.path().join("pid");
        let (def, hash) = put_def(
            &st,
            sh(
                "holder",
                &format!("setsid sleep 60 & echo $! > {}; echo tail", pid_file.display()),
            ),
        );
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&r.id).await;
        assert_eq!(st.run(&r.id).unwrap().status, "succeeded");
        assert_eq!(
            log_lines(&logs, &r.id)[1..],
            ["tail", "log pipes still held by descendants; closing"]
        );
        let pid: i32 = fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        unsafe { libc::kill(pid, libc::SIGKILL) };
        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_timeout_beats_exit_zero() {
        let (_dir, st, _logs, svc) = test_service(2, QueueOptions::default());
        // Child traps SIGTERM and exits 0; timeout must STILL classify as `timeout`!
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "timeout-trap-zero".into(),
                command: "trap 'exit 0' TERM; sleep 10".into(),
                timeout: 1,
                grace: 5,
                stop_signal: "SIGTERM".into(),
                ..Default::default()
            },
        );
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&r.id).await;

        let got = st.run(&r.id).expect("read run");
        assert_eq!(got.status, "timeout");
        assert_eq!(got.end_reason, "timeout");
        assert_eq!(got.exit_code, Some(0));

        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_stop_signal_grace_and_descendant_kill() {
        let (_dir, st, _logs, svc) = test_service(2, QueueOptions::default());
        let marker = _dir.path().join("desc.pid");
        let cmd = format!(
            "trap 'exit 0' TERM; (sleep 30 & echo $! > {}; wait)",
            marker.display()
        );
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "stop-desc".into(),
                command: cmd,
                grace: 1,
                stop_signal: "SIGTERM".into(),
                ..Default::default()
            },
        );
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        assert!(
            eventually(Duration::from_secs(3), || marker.exists()).await,
            "descendant pid file not written"
        );
        let desc_pid: i32 = fs::read_to_string(&marker)
            .unwrap()
            .trim()
            .parse()
            .unwrap();

        svc.stop(&r.id).await.expect("stop");
        svc.wait_run(&r.id).await;

        let got = st.run(&r.id).expect("read run");
        assert_eq!(got.status, "stopped");
        assert_eq!(got.end_reason, "stop_signal");

        // Descendant must be dead (not alive in /proc).
        assert!(
            eventually(Duration::from_secs(2), || {
                unsafe { libc::kill(desc_pid, 0) != 0 }
            })
            .await,
            "descendant {desc_pid} survived process group stop"
        );

        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_descendant_holding_pipe_is_bounded_and_clean() {
        let (_dir, st, logs, svc) = test_service(2, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "pipe-holder".into(),
                command: "echo parent; sleep 15 & echo done".into(),
                ..Default::default()
            },
        );
        let start = Instant::now();
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        svc.wait_run(&r.id).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(8),
            "descendant held run for {elapsed:?}"
        );

        let got = st.run(&r.id).expect("read run");
        assert_eq!(got.status, "succeeded");

        let frames = logs.read(&r.id, 0, 100, None).expect("read logs");
        let texts: Vec<String> = frames
            .iter()
            .map(|f| String::from_utf8_lossy(&f.payload).into_owned())
            .collect();
        assert!(texts.iter().any(|t| t == "parent"), "texts={texts:?}");
        assert!(texts.iter().any(|t| t == "done"), "texts={texts:?}");
        assert!(
            texts
                .iter()
                .any(|t| t.contains("log pipes still held by descendants; closing")),
            "texts={texts:?}"
        );
        assert!(
            !texts.iter().any(|t| t.contains("log pump error")),
            "spurious pump error in {texts:?}"
        );

        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_env_clean_inherit_env_file_secret_env_and_working_dir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let env_file = dir.path().join("job.env");
        fs::write(&env_file, "# comment\n\nFROM_FILE=hello=world\nOVERRIDE=from_file\n").unwrap();
        let secret_file = dir.path().join("secret.txt");
        fs::write(&secret_file, "top-secret\n").unwrap();

        let mut env_map = BTreeMap::new();
        env_map.insert("OVERRIDE".into(), "from_env".into());
        env_map.insert("HOME".into(), dir.path().to_string_lossy().into_owned());

        let mut secret_map = BTreeMap::new();
        secret_map.insert(
            "MY_SECRET".into(),
            format!("file:{}", secret_file.display()),
        );
        std::env::set_var("MINICROND_TEST_SECRET_VAR", "env-secret-val");
        secret_map.insert("MY_ENV_SECRET".into(), "env:MINICROND_TEST_SECRET_VAR".into());

        let sub = dir.path().join("sub");
        fs::create_dir_all(&sub).unwrap();

        let d = Definition {
            name: "env-job".into(),
            kind: model::KIND_JOB.into(),
            shell: "/bin/sh".into(),
            command: "true".into(),
            timezone: "UTC".into(),
            env_base: "clean".into(),
            env_file: env_file.to_string_lossy().into_owned(),
            env: Some(env_map),
            secret_env: Some(secret_map),
            working_dir: "~/sub".into(),
            ..Default::default()
        };
        let r = Run {
            id: "run-123".into(),
            trigger: "manual".into(),
            attempt: 2,
            ..Default::default()
        };

        // Simulate numeric UID without passwd home: explicit HOME is used for ~/sub.
        let no_user: CurrentUserHook = Arc::new(|| Err("no passwd".into()));
        let spec =
            build_command_spec_inner(&d, &r, None, Some(no_user.clone())).expect("build spec");
        assert_eq!(spec.dir.as_deref(), Some(sub.as_path()));

        let env_lookup = |k: &str| -> Option<String> {
            spec.env
                .iter()
                .rev()
                .find(|(ek, _)| &**ek == OsStr::new(k))
                .map(|(_, ev)| ev.to_string_lossy().into_owned())
        };
        assert_eq!(env_lookup("PATH").as_deref(), Some("/usr/bin:/bin"));
        assert_eq!(env_lookup("TZ").as_deref(), Some("UTC"));
        assert_eq!(env_lookup("FROM_FILE").as_deref(), Some("hello=world"));
        assert_eq!(env_lookup("OVERRIDE").as_deref(), Some("from_env"));
        assert_eq!(env_lookup("MY_SECRET").as_deref(), Some("top-secret"));
        assert_eq!(
            env_lookup("MY_ENV_SECRET").as_deref(),
            Some("env-secret-val")
        );
        assert_eq!(env_lookup("MINICROND_JOB").as_deref(), Some("env-job"));
        assert_eq!(env_lookup("MINICROND_RUN_ID").as_deref(), Some("run-123"));
        assert_eq!(env_lookup("MINICROND_TRIGGER").as_deref(), Some("manual"));
        assert_eq!(env_lookup("MINICROND_ATTEMPT").as_deref(), Some("2"));

        // Relative env.HOME rejected when no passwd home.
        let mut bad_home = d.clone();
        bad_home
            .env
            .as_mut()
            .unwrap()
            .insert("HOME".into(), "relative/home".into());
        assert!(build_command_spec_inner(&bad_home, &r, None, Some(no_user.clone())).is_err());

        // `working_dir = "~/sub"` without HOME fails.
        let mut no_home = d.clone();
        no_home.env = None;
        let err = build_command_spec_inner(&no_home, &r, None, Some(no_user.clone())).unwrap_err();
        assert!(err.contains("HOME is unavailable"), "err={err}");

        // `env_base = "inherit"` strips MINICROND_* and (when no passwd home) HOME/USER/LOGNAME.
        std::env::set_var("MINICROND_LEAK_CHECK", "secret");
        let mut inherit_def = d.clone();
        inherit_def.env_base = "inherit".into();
        inherit_def.env = None;
        inherit_def.working_dir = dir.path().to_string_lossy().into_owned();
        let spec_inh =
            build_command_spec_inner(&inherit_def, &r, None, Some(no_user)).expect("inherit spec");
        assert!(!spec_inh
            .env
            .iter()
            .any(|(k, _)| &**k == OsStr::new("MINICROND_LEAK_CHECK")));
        assert!(!spec_inh.env.iter().any(|(k, _)| {
            &**k == OsStr::new("HOME")
                || &**k == OsStr::new("USER")
                || &**k == OsStr::new("LOGNAME")
        }));
        std::env::remove_var("MINICROND_LEAK_CHECK");
        std::env::remove_var("MINICROND_TEST_SECRET_VAR");
    }

    #[tokio::test]
    async fn test_concurrency_cap_queue_fifo_round_robin_expiry_and_cancel() {
        let (_dir, st, _logs, svc) = test_service(
            1,
            QueueOptions {
                max_items: 10,
                max_per_job: 5,
                max_age: Duration::from_secs(60),
                drain_rate: 100,
                ..Default::default()
            },
        );

        let (blocker, b_hash) = put_def(
            &st,
            Definition {
                name: "blocker".into(),
                command: "sleep 30".into(),
                ..Default::default()
            },
        );
        let (job_a, a_hash) = put_def(
            &st,
            Definition {
                name: "job-a".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        let (job_b, b2_hash) = put_def(
            &st,
            Definition {
                name: "job-b".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );

        let r_block = svc
            .trigger(blocker, b_hash, "manual", None)
            .await
            .expect("trigger blocker");
        assert_eq!(r_block.status, "pending");

        // Enqueue 2 of job_a and 1 of job_b while slot is occupied.
        let qa1 = svc
            .trigger(job_a.clone(), a_hash.clone(), "manual", None)
            .await
            .expect("enqueue a1");
        let qa2 = svc
            .trigger(job_a.clone(), a_hash.clone(), "manual", None)
            .await
            .expect("enqueue a2");
        let qb1 = svc
            .trigger(job_b.clone(), b2_hash.clone(), "manual", None)
            .await
            .expect("enqueue b1");
        assert_eq!(qa1.status, "queued");
        assert_eq!(qa2.status, "queued");
        assert_eq!(qb1.status, "queued");

        let qd = svc.queue_diagnostics();
        assert_eq!(qd.depth, 3);

        // Cancel qa2 while queued.
        svc.stop(&qa2.id).await.expect("cancel queued");
        let qa2_row = st.run(&qa2.id).expect("read qa2");
        assert_eq!(qa2_row.status, "stopped");
        assert_eq!(qa2_row.end_reason, "queue_cancelled");

        // Release slot by stopping blocker -> qa1 and qb1 should drain and succeed!
        svc.stop(&r_block.id).await.expect("stop blocker");
        assert!(
            eventually(Duration::from_secs(5), || {
                st.run(&qa1.id).is_ok_and(|r| r.status == "succeeded")
                    && st.run(&qb1.id).is_ok_and(|r| r.status == "succeeded")
            })
            .await,
            "queued runs did not drain"
        );

        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_queue_expiry_and_full_rejection() {
        let (_dir, st, _logs, svc) = test_service(
            1,
            QueueOptions {
                max_items: 1,
                max_per_job: 1,
                max_age: Duration::from_millis(120),
                drain_rate: 100,
                ..Default::default()
            },
        );
        let (blocker, b_hash) = put_def(
            &st,
            Definition {
                name: "hold".into(),
                command: "sleep 30".into(),
                ..Default::default()
            },
        );
        let (qjob, q_hash) = put_def(
            &st,
            Definition {
                name: "qjob".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        let r_hold = svc.trigger(blocker, b_hash, "manual", None).await.unwrap();
        let q1 = svc
            .trigger(qjob.clone(), q_hash.clone(), "manual", None)
            .await
            .unwrap();
        assert_eq!(q1.status, "queued");

        // Second manual trigger hits QueueFull.
        let err = svc
            .trigger(qjob.clone(), q_hash.clone(), "manual", None)
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutorError::QueueFull), "err={err:?}");

        // Wait for q1 to expire while slot stays occupied.
        assert!(
            eventually(Duration::from_secs(3), || {
                st.run(&q1.id)
                    .is_ok_and(|r| r.status == "skipped" && r.end_reason == "queue_expired")
            })
            .await,
            "queued run did not expire"
        );
        let qd = svc.queue_diagnostics();
        assert!(qd.expired >= 1 && qd.rejected >= 1, "qd={qd:?}");

        svc.stop(&r_hold.id).await.unwrap();
        svc.shutdown(Duration::from_secs(5)).await.expect("shutdown");
    }

    #[tokio::test]
    async fn test_adr25_live_queue_unpaced_vs_startup_backlog_paced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let st = Store::open(dir.path(), sqlite::Options::default()).expect("open store");
        let logs = LogStore::new(dir.path().join("logs")).expect("open logstore");

        let (blocker, b_hash) = put_def(
            &st,
            Definition {
                name: "blk".into(),
                command: "sleep 30".into(),
                ..Default::default()
            },
        );
        let (fast, f_hash) = put_def(
            &st,
            Definition {
                name: "fast".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );

        // 1. Live queued items with drain_rate = 1 must NOT be paced (all 4 finish in < 1.5s).
        let svc = Service::new(
            Arc::clone(&st),
            Arc::clone(&logs),
            1,
            256 << 10,
            None,
            QueueOptions {
                max_items: 10,
                max_per_job: 10,
                drain_rate: 1,
                ..Default::default()
            },
        );
        let rb = svc.trigger(blocker, b_hash, "manual", None).await.unwrap();
        let mut live_ids = Vec::new();
        for _ in 0..4 {
            let r = svc
                .trigger(fast.clone(), f_hash.clone(), "manual", None)
                .await
                .unwrap();
            assert_eq!(r.status, "queued");
            live_ids.push(r.id);
        }
        let start = Instant::now();
        svc.stop(&rb.id).await.unwrap();
        assert!(
            eventually(Duration::from_secs(3), || {
                live_ids
                    .iter()
                    .all(|id| st.run(id).is_ok_and(|r| r.status == "succeeded"))
            })
            .await,
            "live queued items did not finish"
        );
        let live_elapsed = start.elapsed();
        assert!(
            live_elapsed < Duration::from_millis(1800),
            "live queued items were unexpectedly paced: {live_elapsed:?}"
        );
        svc.shutdown(Duration::from_secs(5)).await.unwrap();

        // 2. Startup backlog discovered by resume_queue IS paced at drain_rate = 2 (3 items >= ~1s).
        let lim = QueueLimits {
            max_items: 10,
            max_per_job: 10,
            max_bytes: 256 << 10,
            max_age: Duration::from_secs(60),
        };
        let mut backlog_ids = Vec::new();
        for _ in 0..3 {
            let id = uuid::Uuid::now_v7().to_string();
            let run = Run {
                id: id.clone(),
                definition_id: fast.id,
                job: fast.name.clone(),
                kind: model::KIND_JOB.into(),
                revision: fast.revision,
                definition_hash: f_hash.clone(),
                status: "queued".into(),
                trigger: "manual".into(),
                attempt: 1,
                queued_at: Utc::now(),
                log_ref: format!("file:{id}"),
                ..Default::default()
            };
            st.enqueue_run(&run, None, &lim, false).unwrap();
            backlog_ids.push(id);
        }
        let svc2 = Service::new(
            Arc::clone(&st),
            Arc::clone(&logs),
            4,
            256 << 10,
            None,
            QueueOptions {
                max_items: 10,
                max_per_job: 10,
                drain_rate: 2, // 500ms interval => 3 items take >= ~1000ms
                ..Default::default()
            },
        );
        let b_start = Instant::now();
        svc2.resume_queue().await.unwrap();
        assert!(
            eventually(Duration::from_secs(5), || {
                backlog_ids
                    .iter()
                    .all(|id| st.run(id).is_ok_and(|r| r.status == "succeeded"))
            })
            .await,
            "backlog items did not drain"
        );
        let b_elapsed = b_start.elapsed();
        assert!(
            b_elapsed >= Duration::from_millis(850),
            "startup backlog was not paced by drain_rate: {b_elapsed:?}"
        );
        svc2.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_bounded_retries_and_drop_evidence() {
        let cap = 2usize;
        let (_dir, st, _logs, svc) = test_service(
            8,
            QueueOptions {
                max_pending_retries: cap,
                ..Default::default()
            },
        );
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "flaky".into(),
                command: "exit 1".into(),
                retries: 1,
                retry_delay: 60,
                ..Default::default()
            },
        );

        let total = 5usize;
        for _ in 0..total {
            let r = svc
                .trigger(def.clone(), hash.clone(), "manual", None)
                .await
                .unwrap();
            svc.wait_run(&r.id).await;
        }

        assert!(
            eventually(Duration::from_secs(3), || {
                let rs = svc.retry_stats();
                rs.count == cap && rs.dropped == (total - cap) as i64
            })
            .await,
            "retry_stats={:?}",
            svc.retry_stats()
        );

        // Verify skipped/retry_dropped evidence rows were persisted.
        assert!(
            eventually(Duration::from_secs(3), || {
                let runs = st.runs("flaky", 50).unwrap_or_default();
                let dropped_rows = runs
                    .iter()
                    .filter(|r| r.status == "skipped" && r.end_reason == "retry_dropped")
                    .count();
                dropped_rows == total - cap
            })
            .await,
            "retry drop evidence rows not persisted"
        );

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_adr16_degraded_db_finalizer_recovery_and_startup_outcome() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let failing = Arc::new(AtomicBool::new(true));
        let failing_c = Arc::clone(&failing);
        *svc.finish_hook.lock() = Some(Arc::new(move |_| {
            if failing_c.load(Ordering::Acquire) {
                Err(StoreError::Io(io::Error::new(
                    io::ErrorKind::Other,
                    "disk full",
                )))
            } else {
                Ok(())
            }
        }));

        let stored_cb_count = Arc::new(AtomicUsize::new(0));
        let stored_cb_c = Arc::clone(&stored_cb_count);
        svc.set_on_run_stored(Arc::new(move |_| {
            stored_cb_c.fetch_add(1, Ordering::Relaxed);
        }));

        let (worker, w_hash) = put_def(
            &st,
            Definition {
                name: "w1".into(),
                kind: model::KIND_WORKER.into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );

        let r = svc
            .trigger(worker, w_hash, "startup", None)
            .await
            .expect("trigger worker");
        svc.wait_run(&r.id).await;

        // Startup outcome is immediately available in memory even though DB failed.
        let out = svc.take_outcome(&r.id).expect("in-memory startup outcome");
        assert_eq!(out.status, "succeeded");
        assert!(svc.take_outcome(&r.id).is_none());

        assert!(svc.finalizing(&r.id));
        assert!(svc.storage_degraded());
        assert_eq!(svc.persistence_lag().pending, 1);

        // Recover DB and wait for finalizer to persist terminal state + rusage.
        failing.store(false, Ordering::Release);
        svc.finals_wake.notify_one();

        assert!(
            eventually(Duration::from_secs(5), || !svc.finalizing(&r.id)).await,
            "finalizer did not recover"
        );
        assert!(!svc.storage_degraded());
        let got = st.run(&r.id).expect("read recovered run");
        assert_eq!(got.status, "succeeded");
        assert!(got.resource_usage.is_some());
        assert_eq!(svc.persistence_lag().pending, 0);
        assert!(svc.persistence_lag().persisted >= 1);

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_adr19_on_history_unavailable_skip() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "strict-job".into(),
                command: "exit 0".into(),
                on_history_unavailable: "skip".into(),
                ..Default::default()
            },
        );

        // Simulate degraded storage with a pending finalizer so admit_row returns Ok(false) immediately.
        svc.storage_failed("simulated disk outage");
        let dummy = Run {
            id: "dummy-pending".into(),
            definition_id: def.id,
            job: def.name.clone(),
            kind: model::KIND_JOB.into(),
            queued_at: Utc::now(),
            ..Default::default()
        };
        let def_arc = Arc::new(def.clone());
        assert!(svc.spool(&dummy, &def_arc, |it| {
            it.create = true;
            it.next_try = Instant::now() + Duration::from_secs(60);
        }));

        let r = svc
            .trigger(def, hash, "schedule", None)
            .await
            .expect("trigger skip job");
        assert_eq!(r.status, "skipped");
        assert_eq!(r.end_reason, "history_unavailable");
        assert!(svc.run_history_pending(&r.id));

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_with_shutdown_grace_caps_long_grace() {
        let (_dir, st, _logs, svc) = test_service(2, QueueOptions::default());
        svc.set_shutdown_grace(Duration::from_secs(1));

        // Job ignores SIGTERM and has a 30s definition grace; shutdown_grace=1s must cap it!
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "stubborn".into(),
                command: "trap '' TERM; sleep 30".into(),
                grace: 30,
                stop_signal: "SIGTERM".into(),
                ..Default::default()
            },
        );
        let r = svc.trigger(def, hash, "manual", None).await.expect("trigger");
        // Let child install the trap.
        tokio::time::sleep(Duration::from_millis(150)).await;

        let start = Instant::now();
        svc.shutdown(Duration::from_secs(5))
            .await
            .expect("shutdown within grace cap");
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "shutdown did not cap grace at 1s: {elapsed:?}"
        );

        let got = st.run(&r.id).expect("read stopped run");
        assert_eq!(got.status, "stopped");
        assert_eq!(got.end_reason, "stop_signal");
    }

    #[tokio::test]
    async fn test_diagnostics_json_shapes() {
        let (_dir, _st, _logs, svc) = test_service(4, QueueOptions::default());
        let lag_json = serde_json::to_value(svc.persistence_lag()).unwrap();
        for key in [
            "persisted",
            "last_ms",
            "max_ms",
            "total_ms",
            "pending",
            "pending_oldest_age_ms",
        ] {
            assert!(lag_json.get(key).is_some(), "missing {key} in {lag_json}");
        }

        let q_json = serde_json::to_value(svc.queue_diagnostics()).unwrap();
        for key in [
            "enabled",
            "depth",
            "bytes",
            "oldest_age_s",
            "max_items",
            "max_per_job",
            "max_bytes",
            "max_age_s",
            "drain_rate",
            "expired",
            "rejected",
            "unavailable",
            "dropped",
        ] {
            assert!(q_json.get(key).is_some(), "missing {key} in {q_json}");
        }

        let r_json = serde_json::to_value(svc.retry_stats()).unwrap();
        assert_eq!(
            r_json,
            serde_json::json!({"count": 0, "max": 500, "dropped": 0})
        );

        let f_json = serde_json::to_value(svc.finalizer_stats()).unwrap();
        assert_eq!(
            f_json,
            serde_json::json!({"background": 0, "inline": 0, "max": 1024})
        );

        let h_json = serde_json::to_value(svc.run_history_diagnostics()).unwrap();
        assert_eq!(
            h_json,
            serde_json::json!({
                "storage_degraded": false,
                "read_only": false,
                "deferred": 0,
                "dropped": 0,
                "pending": 0
            })
        );

        let pt_json = serde_json::to_value(ProcessTarget {
            run_id: "r1".into(),
            job: "j1".into(),
            kind: "job".into(),
            pid: 42,
            start_id: "999".into(),
        })
        .unwrap();
        assert_eq!(
            pt_json,
            serde_json::json!({
                "run_id": "r1",
                "job": "j1",
                "kind": "job",
                "pid": 42,
                "process_start_id": "999"
            })
        );
    }

    #[tokio::test]
    async fn test_fast_exit_persists_process_identity_50x() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "fast-exit".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        for _ in 0..50 {
            let r = svc
                .trigger(def.clone(), hash.clone(), "manual", None)
                .await
                .expect("trigger");
            svc.wait_run(&r.id).await;
            let got = st.run(&r.id).expect("read run");
            assert_eq!(got.status, "succeeded");
            assert_eq!(got.exit_code, Some(0));
            assert!(got.pid > 0 && got.pgid == got.pid);
            assert!(!got.process_start_id.is_empty());
            assert!(got.started_at.is_some());
            assert!(got.resource_usage.is_some());
        }
        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_overlap_skip_idempotency_scheduled_and_missed() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let (finished_tx, mut finished_rx) = tokio::sync::mpsc::unbounded_channel::<Run>();
        svc.set_on_finished(Arc::new(move |r, _| {
            let _ = finished_tx.send(r.clone());
        }));

        let (def, hash) = put_def(
            &st,
            Definition {
                name: "solo".into(),
                command: "sleep 10".into(),
                on_overlap: "skip".into(),
                ..Default::default()
            },
        );

        let idem1 = Idempotency {
            principal: "admin".into(),
            operation: "trigger".into(),
            key: "k1".into(),
            request_hash: "h1".into(),
        };
        let (first, replayed) = svc
            .trigger_idempotent(def.clone(), hash.clone(), "manual", None, Some(idem1.clone()))
            .await
            .expect("first trigger");
        assert!(!replayed);

        // Second trigger without idempotency key hits overlap_skip.
        let second = svc
            .trigger(def.clone(), hash.clone(), "manual", None)
            .await
            .expect("second trigger");
        assert_eq!(second.status, "skipped");
        assert_eq!(second.end_reason, "overlap_skip");
        let cb = finished_rx.recv().await.expect("skip callback");
        assert_eq!(cb.id, second.id);

        // Replay with same key returns original run; different hash conflicts.
        let (replayed_run, was_replayed) = svc
            .trigger_idempotent(def.clone(), hash.clone(), "manual", None, Some(idem1))
            .await
            .expect("replay");
        assert!(was_replayed);
        assert_eq!(replayed_run.id, first.id);

        let conflict_idem = Idempotency {
            principal: "admin".into(),
            operation: "trigger".into(),
            key: "k1".into(),
            request_hash: "different-hash".into(),
        };
        let err = svc
            .trigger_idempotent(def.clone(), hash.clone(), "manual", None, Some(conflict_idem))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ExecutorError::IdempotencyConflict),
            "err={err:?}"
        );

        // record_missed & scheduled occurrence dedup.
        let sched_at = Utc::now();
        let missed = svc
            .record_missed(def.clone(), hash.clone(), 3, sched_at)
            .await
            .expect("record_missed");
        assert_eq!(missed.status, "missed");
        assert_eq!(missed.end_reason, "crash_recovery");
        assert_eq!(missed.missed_count, 3);
        let dup_missed = svc
            .record_missed(def.clone(), hash.clone(), 3, sched_at)
            .await
            .expect("dup record_missed returns existing");
        assert_eq!(dup_missed.id, missed.id);

        // Disabled definition refused.
        let mut disabled = def.clone();
        disabled.enabled = Some(false);
        assert!(matches!(
            svc.trigger(disabled, hash.clone(), "manual", None)
                .await
                .unwrap_err(),
            ExecutorError::Disabled
        ));

        // Stop unknown run returns NotFound.
        assert!(matches!(
            svc.stop("nonexistent-run").await.unwrap_err(),
            ExecutorError::NotFound
        ));

        svc.stop(&first.id).await.expect("stop first");
        svc.wait_run(&first.id).await;
        svc.shutdown(Duration::from_secs(5)).await.unwrap();

        // Trigger after shutdown returns Shutdown.
        assert!(matches!(
            svc.trigger(def, hash, "manual", None).await.unwrap_err(),
            ExecutorError::Shutdown
        ));
    }

    #[tokio::test]
    async fn test_round_robin_queue_fairness() {
        let (_dir, st, _logs, svc) = test_service(
            1,
            QueueOptions {
                max_items: 10,
                max_per_job: 10,
                drain_rate: 100,
                ..Default::default()
            },
        );
        let order = Arc::new(Mutex::new(Vec::<String>::new()));
        let order_c = Arc::clone(&order);
        svc.set_on_finished(Arc::new(move |r, _| {
            if r.job != "blk" {
                order_c.lock().push(r.job.clone());
            }
        }));

        let (blk, blk_h) = put_def(
            &st,
            Definition {
                name: "blk".into(),
                command: "sleep 30".into(),
                ..Default::default()
            },
        );
        let (ja, ja_h) = put_def(
            &st,
            Definition {
                name: "job-a".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        let (jb, jb_h) = put_def(
            &st,
            Definition {
                name: "job-b".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );

        let rb = svc.trigger(blk, blk_h, "manual", None).await.unwrap();
        // Queue A, A, B -> round-robin should serve A, then B, then A.
        svc.trigger(ja.clone(), ja_h.clone(), "manual", None)
            .await
            .unwrap();
        svc.trigger(ja.clone(), ja_h.clone(), "manual", None)
            .await
            .unwrap();
        svc.trigger(jb.clone(), jb_h.clone(), "manual", None)
            .await
            .unwrap();

        svc.stop(&rb.id).await.unwrap();
        assert!(
            eventually(Duration::from_secs(5), || order.lock().len() == 3).await,
            "order={:?}",
            *order.lock()
        );
        assert_eq!(*order.lock(), vec!["job-a", "job-b", "job-a"]);
        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_retry_executes_next_attempt() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let flag = _dir.path().join("retry.flag");
        let cmd = format!(
            "if [ -f {} ]; then exit 0; else touch {}; exit 1; fi",
            flag.display(),
            flag.display()
        );
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "self-heal".into(),
                command: cmd,
                retries: 2,
                retry_delay: 1,
                ..Default::default()
            },
        );

        let r1 = svc.trigger(def, hash, "manual", None).await.unwrap();
        svc.wait_run(&r1.id).await;
        assert_eq!(st.run(&r1.id).unwrap().status, "failed");

        assert!(
            eventually(Duration::from_secs(5), || {
                st.runs("self-heal", 10)
                    .unwrap_or_default()
                    .iter()
                    .any(|r| {
                        r.attempt == 2
                            && r.trigger == "retry"
                            && r.parent_run_id == r1.id
                            && r.status == "succeeded"
                    })
            })
            .await,
            "retry attempt 2 did not succeed"
        );
        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_monitor_targets_and_classify_matrix() {
        let (_dir, st, _logs, svc) = test_service(4, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "mon-job".into(),
                command: "sleep 10".into(),
                ..Default::default()
            },
        );
        let r1 = svc
            .trigger(def.clone(), hash.clone(), "manual", None)
            .await
            .unwrap();
        let r2 = svc
            .trigger(def.clone(), hash.clone(), "manual", None)
            .await
            .unwrap();
        assert!(
            eventually(Duration::from_secs(2), || {
                let (t, total) = svc.monitor_targets(2);
                total == 2 && t.iter().all(|p| p.pid > 0 && !p.start_id.is_empty())
            })
            .await
        );
        let (one, total) = svc.monitor_targets(1);
        assert_eq!(one.len(), 1);
        assert_eq!(total, 2);
        let (none, total0) = svc.monitor_targets(0);
        assert!(none.is_empty());
        assert_eq!(total0, 2);

        // Verify classify matrix.
        let mk_exit = |code: i32| {
            Ok(ExitResult {
                status: (code & 0xff) << 8,
                usage: None,
            })
        };
        let mk_sig = |sig: i32| {
            Ok(ExitResult {
                status: sig & 0x7f,
                usage: None,
            })
        };
        assert_eq!(
            classify(&mk_exit(0), Some(RunCause::Timeout), &[0]),
            ("timeout".into(), "timeout".into(), Some(0), "".into())
        );
        assert_eq!(
            classify(&mk_exit(0), Some(RunCause::Stopped), &[0]),
            ("stopped".into(), "stop_signal".into(), Some(0), "".into())
        );
        assert_eq!(
            classify(&mk_exit(2), None, &[0, 2]),
            ("succeeded".into(), "exit".into(), Some(2), "".into())
        );
        assert_eq!(
            classify(&mk_sig(libc::SIGKILL), None, &[0]),
            ("failed".into(), "signal".into(), Some(-1), "killed".into())
        );
        assert_eq!(
            classify(&mk_exit(3), None, &[0]),
            ("failed".into(), "exit_nonzero".into(), Some(3), "".into())
        );

        svc.stop(&r1.id).await.unwrap();
        svc.stop(&r2.id).await.unwrap();
        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_cleanup_recovered_kills_matching_process_group() {
        let (_dir, _st, _logs, svc) = test_service(2, QueueOptions::default());
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let mut child = cmd.spawn().expect("spawn orphan");
        let pid = child.id() as i32;
        let start_id = procstats::read_start_id(pid).expect("read start id");

        // Mismatched start_id must NOT kill it.
        svc.cleanup_recovered(&[Run {
            boot_id: svc.boot_id.clone(),
            pid,
            pgid: pid,
            process_start_id: "wrong-start-id".into(),
            ..Default::default()
        }]);
        assert!(child.try_wait().unwrap().is_none());

        // Matching boot_id + pid + pgid + start_id MUST kill it.
        svc.cleanup_recovered(&[Run {
            boot_id: svc.boot_id.clone(),
            pid,
            pgid: pid,
            process_start_id: start_id,
            ..Default::default()
        }]);
        let status = child.wait().expect("reap killed orphan");
        assert!(!status.success());

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_adr16_finalizer_overflow_drops_history_without_blocking_execution() {
        let (_dir, st, _logs, svc) = test_service(
            4,
            QueueOptions {
                max_finalizers: 2,
                ..Default::default()
            },
        );
        *svc.finish_hook.lock() = Some(Arc::new(|_| {
            Err(StoreError::Io(io::Error::new(
                io::ErrorKind::Other,
                "disk full",
            )))
        }));

        let (def, hash) = put_def(
            &st,
            Definition {
                name: "overflow-job".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );

        let completed = Arc::new(AtomicUsize::new(0));
        let completed_c = Arc::clone(&completed);
        svc.set_on_finished(Arc::new(move |r, _| {
            if r.status == "succeeded" {
                completed_c.fetch_add(1, Ordering::Relaxed);
            }
        }));

        for _ in 0..5 {
            let r = svc
                .trigger(def.clone(), hash.clone(), "manual", None)
                .await
                .expect("trigger even under finalizer overflow");
            svc.wait_run(&r.id).await;
        }

        assert_eq!(completed.load(Ordering::Relaxed), 5);
        let (bg, inline) = svc.finalizers();
        assert_eq!(bg, 2);
        assert_eq!(inline, 0);
        let (_deferred, dropped) = svc.history_counts();
        assert!(dropped >= 3, "expected >= 3 dropped, got {dropped}");

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_combined_pipe_pump_saturated_stdout_stderr_and_frame_sync_path() {
        let (_dir, st, logs, svc) = test_service(4, QueueOptions::default());

        // Emit >20 KiB on stdout AND >20 KiB on stderr concurrently so
        // `pump_pipes` exercises coalescing, >16 KiB chunks, alternation, and
        // `MAX_PIPE_CHUNKS_PER_TURN` yielding.
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "chatty-both".into(),
                command: "i=0; while [ $i -lt 250 ]; do \
                          printf 'out-%03d-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\n' $i; \
                          printf 'err-%03d-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\\n' $i >&2; \
                          i=$((i+1)); done"
                    .into(),
                ..Default::default()
            },
        );

        let r = svc
            .trigger(def.clone(), hash.clone(), "manual", None)
            .await
            .expect("trigger chatty");
        svc.wait_run(&r.id).await;
        assert_eq!(st.run(&r.id).unwrap().status, "succeeded");

        let frames = logs.read(&r.id, 0, 1000, None).expect("read chatty logs");
        assert_eq!(frames.len(), 501, "expected 1 system + 250 out + 250 err");
        assert_eq!(frames[0].stream, logstore::SYSTEM);
        assert!(String::from_utf8_lossy(&frames[0].payload).starts_with("process started as "));
        let out_n = frames.iter().filter(|f| f.stream == logstore::STDOUT).count();
        let err_n = frames.iter().filter(|f| f.stream == logstore::STDERR).count();
        assert_eq!(out_n, 250);
        assert_eq!(err_n, 250);

        // Also exercise frame-sync mode (`is_frame_sync() == true`) where
        // startup `write_system` uses `spawn_blocking` + `pump_ready` gate.
        logs.set_frame_sync(true);
        let (def_fs, hash_fs) = put_def(
            &st,
            Definition {
                name: "frame-sync-job".into(),
                command: "echo hello-fs; echo err-fs >&2".into(),
                ..Default::default()
            },
        );
        let r2 = svc
            .trigger(def_fs, hash_fs, "manual", None)
            .await
            .expect("trigger frame-sync");
        svc.wait_run(&r2.id).await;
        assert_eq!(st.run(&r2.id).unwrap().status, "succeeded");
        let frames2 = logs.read(&r2.id, 0, 100, None).expect("read fs logs");
        assert_eq!(frames2.len(), 3, "frames2={frames2:?}");
        assert_eq!(frames2[0].stream, logstore::SYSTEM);
        assert!(String::from_utf8_lossy(&frames2[0].payload).starts_with("process started as "));

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_trigger_scheduled_zero_clone_and_lazy_done_wait() {
        let (_dir, st, logs, svc) = test_service(4, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "sched-zero-clone".into(),
                command: "echo scheduled-ok".into(),
                ..Default::default()
            },
        );
        let def_arc = Arc::new(def);
        let hash_arc: Arc<str> = Arc::from(hash);
        let scheduled =
            DateTime::<Utc>::from_timestamp_micros(Utc::now().timestamp_micros()).unwrap();

        svc.trigger_scheduled(Arc::clone(&def_arc), Arc::clone(&hash_arc), scheduled)
            .await
            .expect("trigger_scheduled");

        assert!(
            eventually(Duration::from_secs(5), || {
                st.runs("sched-zero-clone", 5)
                    .is_ok_and(|runs| runs.len() == 1 && runs[0].status == "succeeded")
            })
            .await,
            "scheduled run did not succeed"
        );
        let run = st.runs("sched-zero-clone", 5).unwrap().pop().unwrap();
        assert_eq!(run.trigger, "schedule");
        assert_eq!(run.scheduled_for, Some(scheduled));
        assert!(run.resource_usage.is_some());
        let frames = logs.read(&run.id, 0, 10, None).unwrap();
        assert!(frames.iter().any(|f| f.payload == b"scheduled-ok"));

        // Exercise lazy `ActiveRun` done notification both before and after mark_done.
        let active = ActiveRun::new("lazy-1".into(), def_arc, false);
        assert!(!active.is_done());
        let mut rx_before = active.subscribe_done();
        assert!(!*rx_before.borrow());
        active.mark_done();
        assert!(active.is_done());
        rx_before.wait_for(|&d| d).await.unwrap();
        let rx_after = active.subscribe_done();
        assert!(*rx_after.borrow());

        // Exercise mark_done when nobody ever subscribed (0 watch::channel allocs).
        let active_no_waiter = ActiveRun::new("lazy-2".into(), Arc::new(Definition::default()), false);
        active_no_waiter.mark_done();
        assert!(active_no_waiter.is_done());
        let rx_late = active_no_waiter.subscribe_done();
        assert!(*rx_late.borrow());

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    /// Holds SQLite's write lock from a second connection until dropped.
    fn lock_database(dir: &tempfile::TempDir) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open(dir.path().join("minicrond.db")).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        conn
    }

    /// A drain pass that fails to start an item gives its slot back without
    /// waking the queue: a wake would end the loop's own backoff at once and
    /// spin against a failing database.
    #[tokio::test]
    async fn test_failed_drain_step_leaves_no_wake_behind() {
        let (dir, st, _logs, svc) = test_service(1, QueueOptions::default());
        let (def, hash) = put_def(
            &st,
            Definition {
                name: "drain-fails".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        let queued = Run {
            id: uuid::Uuid::now_v7().to_string(),
            definition_id: def.id,
            job: def.name.clone(),
            kind: def.kind.clone(),
            revision: def.revision,
            definition_hash: hash,
            status: "queued".into(),
            trigger: "manual".into(),
            attempt: 1,
            queued_at: Utc::now(),
            ..Default::default()
        };
        st.enqueue_run(&queued, None, &svc.queue_limits(), false)
            .unwrap();
        svc.queue.depth.store(1, Ordering::Release);

        let conn = rusqlite::Connection::open(dir.path().join("minicrond.db")).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_dequeue BEFORE UPDATE OF status ON runs
             WHEN OLD.status='queued' BEGIN SELECT RAISE(ABORT,'disk full'); END",
        )
        .unwrap();

        let err = svc
            .drain_step(&mut HashMap::new(), &mut 0, &mut None)
            .await
            .err()
            .expect("dequeue must fail");
        assert!(err.contains("disk full"), "err={err}");
        assert_eq!(svc.capacity.available_permits(), 1, "slot not returned");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), svc.queue.wake.notified())
                .await
                .is_err(),
            "a failed drain step woke the queue loop"
        );

        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    /// An enqueue the caller was told had failed must not commit afterwards:
    /// nothing counts or wakes the queue for such a run, and a retry of the
    /// trigger would run the job twice.
    #[tokio::test]
    async fn test_timed_out_enqueue_leaves_no_queued_run() {
        let (dir, st, _logs, svc) = test_service(1, QueueOptions::default());
        let (hold, hold_hash) = put_def(
            &st,
            Definition {
                name: "hold".into(),
                command: "sleep 30".into(),
                ..Default::default()
            },
        );
        let (late, late_hash) = put_def(
            &st,
            Definition {
                name: "late".into(),
                command: "exit 0".into(),
                ..Default::default()
            },
        );
        let running = svc.trigger(hold, hold_hash, "manual", None).await.unwrap();
        assert!(
            eventually(Duration::from_secs(3), || {
                st.run(&running.id).is_ok_and(|r| r.status == "running")
            })
            .await
        );

        let lock = lock_database(&dir);
        let err = svc
            .trigger(late, late_hash, "manual", None)
            .await
            .expect_err("enqueue must time out");
        assert!(matches!(err, ExecutorError::QueueUnavailable), "err={err:?}");
        lock.execute_batch("ROLLBACK").unwrap();

        // The abandoned write gets the lock now; give it time to finish.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let runs = st.runs("late", 5).unwrap();
        assert!(
            runs.iter().all(|r| r.status != "queued"),
            "a rejected trigger was queued: {runs:?}"
        );
        assert_eq!(st.queue_stats().unwrap().depth, 0);

        svc.stop(&running.id).await.unwrap();
        svc.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    /// The kernel cuts process names at 15 bytes, which can split a multi-byte
    /// character, so `/proc/<pid>/stat` is not always valid UTF-8.
    #[test]
    fn test_group_member_with_non_utf8_name_is_alive() {
        let dir = tempfile::tempdir().unwrap();
        let shell = dir.path().join(OsStr::from_bytes(b"x\xc3"));
        fs::copy(fs::canonicalize("/bin/sh").unwrap(), &shell).unwrap();
        let mut child = Command::new(&shell)
            .args(["-c", "read line; :"])
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pgid = child.id() as i32;
        let alive = group_has_live_member(pgid);
        drop(child.stdin.take());
        child.wait().unwrap();
        assert!(alive, "a running process was reported as gone");
    }

    /// Env and secret files are bytes: a value that is not UTF-8 must reach the
    /// child unchanged.
    #[test]
    fn test_env_and_secret_files_keep_non_utf8_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret");
        fs::write(&secret, b"p\xe9ss\xff\n").unwrap();
        let env_file = dir.path().join("env");
        fs::write(&env_file, b"LATIN=caf\xe9\n").unwrap();
        let d = Definition {
            name: "bytes".into(),
            shell: "/bin/sh".into(),
            command: "true".into(),
            env_file: env_file.to_string_lossy().into_owned(),
            secret_env: Some(BTreeMap::from([(
                "SECRET".to_string(),
                format!("file:{}", secret.display()),
            )])),
            ..Default::default()
        };
        let r = Run::default();
        let spec = build_command_spec_inner(&d, &r, None, None).unwrap();
        let value = |name: &str| {
            spec.env
                .iter()
                .find(|(k, _)| &**k == OsStr::new(name))
                .map(|(_, v)| v.as_bytes().to_vec())
        };
        assert_eq!(value("SECRET").as_deref(), Some(&b"p\xe9ss\xff"[..]));
        assert_eq!(value("LATIN").as_deref(), Some(&b"caf\xe9"[..]));
    }

    /// Without a usable pidfd each child is waited for on a thread. Those waits
    /// last as long as the child, so they must not occupy the runtime's small
    /// blocking pool, which every database call needs.
    #[test]
    fn test_child_wait_without_pidfd_leaves_blocking_pool_free() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            let mut child = Command::new("/bin/sh")
                .args(["-c", "read line; exit 7"])
                .stdin(Stdio::piped())
                .spawn()
                .unwrap();
            let reaped = AtomicBool::new(false);
            let mut waiter = ChildWaiter::on_thread(child.id() as i32, &reaped);
            let pool = tokio::time::timeout(
                Duration::from_millis(500),
                tokio::task::spawn_blocking(|| ()),
            )
            .await;
            drop(child.stdin.take());
            let exit = waiter.wait().await.unwrap();
            assert_eq!(libc::WEXITSTATUS(exit.status), 7);
            assert!(exit.usage.is_some());
            assert!(pool.is_ok(), "a running child occupied the blocking pool");
        });
    }

    /// Like Go, a `run_as` job enters its directory as the target user. Needs
    /// root; run it with `sudo <test binary> run_as_enters`.
    #[test]
    fn test_run_as_enters_working_dir_as_target_user() {
        if unsafe { libc::geteuid() } != 0 {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mut d = Definition {
            name: "as-nobody".into(),
            shell: "/bin/sh".into(),
            command: "id -u; id -g; pwd".into(),
            run_as: "nobody".into(),
            working_dir: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let r = Run::default();
        let run = |d: &Definition| {
            let spec = build_command_spec_inner(d, &r, None, None).unwrap();
            let (mut out, stdout_w) = io::pipe().unwrap();
            let child = build_std_command(&spec, None, stdout_w.into(), File::open("/dev/null").unwrap().into())
                .spawn();
            let mut text = String::new();
            child.map(|mut c| {
                out.read_to_string(&mut text).unwrap();
                c.wait().unwrap();
                text
            })
        };

        let err = run(&d).expect_err("nobody cannot enter root's private directory");
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
        d.working_dir = dir.path().to_string_lossy().into_owned();
        let out = run(&d).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_ne!(lines[0], "0", "{out}");
        assert_eq!(lines[2], d.working_dir, "{out}");
    }

    #[test]
    fn cached_inherited_env_matches_default_filtering_and_overlays() {
        let cached = vec![
            (OsString::from("APP_ENV"), OsString::from("production"), false),
            (OsString::from("HOME"), OsString::from("/var/www"), true),
            (OsString::from("USER"), OsString::from("www-data"), true),
            (OsString::from("LOGNAME"), OsString::from("www-data"), true),
        ];
        let mut d = Definition {
            name: "artisan".into(),
            kind: crate::model::KIND_JOB.into(),
            command: "true".into(),
            timezone: "UTC".into(),
            env_base: "inherit".into(),
            ..Default::default()
        };
        let mut extra = BTreeMap::new();
        extra.insert("CUSTOM".into(), "42".into());
        d.env = Some(extra);

        let r = Run {
            id: "r-env-1".into(),
            trigger: "manual".into(),
            attempt: 1,
            ..Default::default()
        };

        // With non-empty home: HOME/USER/LOGNAME and APP_ENV are preserved.
        let with_home = build_environment(
            &d,
            Cow::Borrowed("/var/www"),
            &r,
            Cow::Borrowed("/usr/bin:/bin"),
            Some(&cached),
        )
        .unwrap();
        let keys_with_home: Vec<String> = with_home
            .iter()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        assert!(keys_with_home.contains(&"APP_ENV".to_string()));
        assert!(keys_with_home.contains(&"HOME".to_string()));
        assert!(keys_with_home.contains(&"USER".to_string()));
        assert!(keys_with_home.contains(&"CUSTOM".to_string()));
        assert!(keys_with_home.contains(&"MINICROND_JOB".to_string()));

        // With empty home: HOME/USER/LOGNAME are stripped, APP_ENV stays.
        let without_home = build_environment(
            &d,
            Cow::Borrowed(""),
            &r,
            Cow::Borrowed("/usr/bin:/bin"),
            Some(&cached),
        )
        .unwrap();
        let keys_no_home: Vec<String> = without_home
            .iter()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        assert!(keys_no_home.contains(&"APP_ENV".to_string()));
        assert!(!keys_no_home.contains(&"HOME".to_string()));
        assert!(!keys_no_home.contains(&"USER".to_string()));
        assert!(!keys_no_home.contains(&"LOGNAME".to_string()));
    }
}
