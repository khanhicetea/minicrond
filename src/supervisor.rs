//! Worker supervisor keeping one-instance local workers alive.
//!
//! Ported from Go's `internal/supervisor/` (`supervisor.go`, `exhaustion.go`).
//!
//! Architecture invariants:
//! - Zero polling and zero per-worker OS threads: each supervised worker runs
//!   as a lightweight Tokio task awaiting `exec.wait(&run_id)`
//!   (`watch::Receiver<bool>`) inside `tokio::select!` with its
//!   `CancellationToken`.
//! - Strict lock ordering:
//!   1. `lifecycle` (`tokio::sync::Mutex`) serializes `reload`, `reconcile`,
//!      `start_definition`, `restart`, and async replacement starts. NEVER
//!      acquired by `stop` or `shutdown`.
//!   2. `state_mu` (`tokio::sync::Mutex`) serializes durable exhaustion writes
//!      (`save_worker_exhaustion`) against operator resets
//!      (`clear_worker_exhaustion`). NEVER held across `mu` during I/O, and
//!      NEVER acquired by `stop` or `shutdown`.
//!   3. `mu` (`parking_lot::Mutex`) guards short in-memory critical sections.
//! - ADR-14 durable worker exhaustion with retry/backoff, epoch fencing, and
//!   revision-conflict handling.
//! - ADR-16 execution-first restart decisions from executor in-memory outcomes
//!   (`take_outcome`), never waiting on failing metadata storage.
//! - ADR-25 quiet registry edits (`reconcile`) leaving unchanged running and
//!   unchanged `settled` workers untouched, versus full operator reset
//!   (`reload`).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::executor::{self, ExecutorError};
use crate::fault;
use crate::model::{self, Definition, Run, WorkerExhaustion};
use crate::store::{Store, StoreError};
use crate::{log_error, log_warn};

// ============================================================================
// Constants
// ============================================================================

/// Timeout for durable exhaustion clear/save metadata operations.
const EXHAUSTION_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Backoff bounds when retrying a failed durable exhaustion write.
const EXHAUSTION_RETRY_MIN: Duration = Duration::from_secs(1);
const EXHAUSTION_RETRY_MAX: Duration = Duration::from_secs(30);

/// Backoff bounds for `terminal_run` fallback polling when an outcome is
/// unexpectedly missing from executor memory.
const TERMINAL_POLL_MIN: Duration = Duration::from_millis(500);
const TERMINAL_POLL_MAX: Duration = Duration::from_secs(30);

/// Maximum byte length of the persisted exhaustion reason string.
const MAX_EXHAUSTION_REASON_BYTES: usize = 512;

// ============================================================================
// Public Types
// ============================================================================

/// Callback invoked after a worker's restart exhaustion is durably persisted.
pub type OnExhaustedCallback = Arc<dyn Fn(Definition, WorkerExhaustion) + Send + Sync>;

fn is_false(v: &bool) -> bool {
    !*v
}

/// Operator supervision facts for one worker definition.
///
/// Field names and omission rules match Go's `supervisor.State` JSON contract
/// used by `GET /api/v1/jobs`, `GET /api/v1/jobs/{name}`, and
/// `GET /api/v1/workers/states`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub held: bool,
    pub active: bool,
    pub failures: i64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exhaustion: Option<WorkerExhaustion>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub exhaustion_pending: bool,
}

// ============================================================================
// Internal Executor Abstraction
// ============================================================================

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Process lifecycle surface used by supervision. Production uses
/// [`executor::Service`]; unit tests may inject deterministic fakes.
trait WorkerExecutor: Send + Sync {
    fn trigger<'a>(
        &'a self,
        cancel: CancellationToken,
        d: Arc<Definition>,
        hash: Arc<str>,
        trigger: &'a str,
        scheduled: Option<DateTime<Utc>>,
    ) -> BoxFuture<'a, Result<Run, ExecutorError>>;

    fn wait(&self, run_id: &str) -> Option<watch::Receiver<bool>>;

    /// Returns the in-memory result of a finished startup run so restart
    /// decisions never wait for the database (ADR-16).
    fn take_outcome(&self, run_id: &str) -> Option<Run>;

    fn finalizing(&self, run_id: &str) -> bool;

    fn stop<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>>;

    /// Stops a run because the daemon is stopping, so `scheduler.shutdown_grace`
    /// caps its grace period.
    fn stop_for_shutdown(&self, run_id: &str) -> bool;
}

impl WorkerExecutor for executor::Service {
    fn trigger<'a>(
        &'a self,
        _cancel: CancellationToken,
        d: Arc<Definition>,
        hash: Arc<str>,
        trigger: &'a str,
        scheduled: Option<DateTime<Utc>>,
    ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
        Box::pin(async move { self.trigger_arc(d, hash, trigger, scheduled).await })
    }

    fn wait(&self, run_id: &str) -> Option<watch::Receiver<bool>> {
        self.wait(run_id)
    }

    fn take_outcome(&self, run_id: &str) -> Option<Run> {
        self.take_outcome(run_id)
    }

    fn finalizing(&self, run_id: &str) -> bool {
        self.finalizing(run_id)
    }

    fn stop<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
        Box::pin(async move { self.stop(run_id).await })
    }

    fn stop_for_shutdown(&self, run_id: &str) -> bool {
        self.stop_for_shutdown(run_id)
    }
}

// ============================================================================
// Panic Isolation Future Wrapper
// ============================================================================

/// Zero-allocation future wrapper isolating unwinding panics inside async
/// worker supervision loops (Tokio equivalent of Go's `fault.Call`).
struct CatchUnwindFuture<F>(AssertUnwindSafe<F>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, String>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is structurally pinned to its inner future `F`. On
        // unwind we immediately return `Poll::Ready(Err(_))` so `F` is never
        // polled again.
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

// ============================================================================
// Supervisor State & Guards
// ============================================================================

struct WorkerLoop {
    cancel: CancellationToken,
    def: Arc<Definition>,
    done_tx: watch::Sender<bool>,
}

struct Inner {
    root_cancel: Option<CancellationToken>,
    closing: bool,
    holds: HashMap<String, bool>,
    failures: HashMap<String, i64>,
    active: HashMap<String, String>,
    worker_cancels: HashMap<String, CancellationToken>,
    worker_done: HashMap<String, watch::Receiver<bool>>,
    worker_defs: HashMap<String, Arc<Definition>>,
    /// Workers committed to leaving the loop (e.g. after exhaustion); `reload`
    /// must replace them instead of retaining them.
    retiring: HashMap<String, bool>,
    /// Definition of each worker whose loop ended on its own (operator stop,
    /// restart policy, exhaustion). `reconcile` leaves such a worker down until
    /// its definition changes; `reload` and `start_definition` clear it.
    settled: HashMap<String, Arc<Definition>>,
    restart_seq: HashMap<String, u64>,
    restart_defs: HashMap<String, Arc<Definition>>,
    restart_gen: u64,
    epochs: HashMap<String, u64>,
    /// Default epoch for names without an explicit reset.
    epoch_base: u64,
    /// Monotonic reset token counter; full reload clears `epochs` without
    /// ever reusing a previous epoch value.
    epoch_seq: u64,
    exhausted: HashMap<String, WorkerExhaustion>,
    pending: HashMap<String, bool>,
    on_exhausted: Option<OnExhaustedCallback>,
    /// Active supervision loop and async restart-replacement task handles.
    handles: HashMap<u64, JoinHandle<()>>,
    next_handle_id: u64,
    running_loops: usize,
    loops_zero_tx: watch::Sender<bool>,
}

impl Inner {
    fn new(on_exhausted: Option<OnExhaustedCallback>) -> Self {
        let (loops_zero_tx, _) = watch::channel(true);
        Self {
            root_cancel: None,
            closing: false,
            holds: HashMap::new(),
            failures: HashMap::new(),
            active: HashMap::new(),
            worker_cancels: HashMap::new(),
            worker_done: HashMap::new(),
            worker_defs: HashMap::new(),
            retiring: HashMap::new(),
            settled: HashMap::new(),
            restart_seq: HashMap::new(),
            restart_defs: HashMap::new(),
            restart_gen: 0,
            epochs: HashMap::new(),
            epoch_base: 0,
            epoch_seq: 0,
            exhausted: HashMap::new(),
            pending: HashMap::new(),
            on_exhausted,
            handles: HashMap::new(),
            next_handle_id: 0,
            running_loops: 0,
            loops_zero_tx,
        }
    }

    fn epoch(&self, name: &str) -> u64 {
        self.epochs.get(name).copied().unwrap_or(self.epoch_base)
    }

    fn bump_restart(&mut self, name: &str) -> u64 {
        self.restart_gen += 1;
        self.restart_seq.insert(name.to_string(), self.restart_gen);
        self.restart_gen
    }

    fn register_loop(&mut self) -> u64 {
        self.next_handle_id += 1;
        let id = self.next_handle_id;
        self.running_loops += 1;
        self.loops_zero_tx.send_replace(false);
        id
    }

    fn start_locked(&mut self, d: Arc<Definition>) -> WorkerLoop {
        let name = d.name.clone();
        self.bump_restart(&name);
        self.restart_defs.remove(&name);
        self.failures.insert(name.clone(), 0);
        self.holds.remove(&name);
        let root = self
            .root_cancel
            .get_or_insert_with(CancellationToken::new);
        let worker_cancel = root.child_token();
        let (done_tx, done_rx) = watch::channel(false);
        self.worker_cancels
            .insert(name.clone(), worker_cancel.clone());
        self.worker_done.insert(name.clone(), done_rx);
        self.worker_defs.insert(name.clone(), Arc::clone(&d));
        self.retiring.remove(&name);
        self.settled.remove(&name);
        WorkerLoop {
            cancel: worker_cancel,
            def: d,
            done_tx,
        }
    }

    fn state(&self, name: &str) -> State {
        let active = self.active.contains_key(name);
        let held = self.holds.get(name).copied().unwrap_or(false);
        let failures = self.failures.get(name).copied().unwrap_or(0);
        let mut status = "stopped";
        if active {
            status = "running";
        } else if self.worker_cancels.contains_key(name) {
            status = "restarting";
        }
        if held {
            status = "held";
        }
        let mut state = State {
            held,
            active,
            failures,
            status: status.to_string(),
            exhaustion: None,
            exhaustion_pending: false,
        };
        if let Some(outcome) = self.exhausted.get(name) {
            state.status = "exhausted".to_string();
            state.exhaustion = Some(outcome.clone());
            state.exhaustion_pending = self.pending.get(name).copied().unwrap_or(false);
        }
        state
    }
}

/// RAII guard tracking a spawned supervision task so `shutdown` can join all
/// tasks cleanly even on panic or cancellation.
struct LoopTaskGuard {
    sup: Arc<Supervisor>,
    handle_id: u64,
}

impl Drop for LoopTaskGuard {
    fn drop(&mut self) {
        let mut inner = self.sup.mu.lock();
        inner.handles.remove(&self.handle_id);
        inner.running_loops = inner.running_loops.saturating_sub(1);
        if inner.running_loops == 0 {
            inner.loops_zero_tx.send_replace(true);
        }
    }
}

enum PersistWriteResult {
    Ok,
    Stale,
    Cancelled,
    Err(String),
}

// ============================================================================
// Supervisor
// ============================================================================

/// Supervises one-instance local workers.
///
/// A worker run that exits is restarted per policy (`always`, `on-failure`,
/// `never`); consecutive exits that never reach `healthy_after` count toward
/// `max_restart_attempts` (or exponential backoff when `restart_backoff_max > 0`).
/// An operator hold (`stop`) suppresses restart, including under
/// `restart = "always"`, until `start_definition`, `restart`, or `reload` lifts it.
pub struct Supervisor {
    self_weak: Weak<Self>,
    store: Arc<Store>,
    exec: Arc<dyn WorkerExecutor>,
    /// Serializes `reload`, `reconcile`, `start_definition`, `restart`, and
    /// async replacement starts. NEVER acquired by `stop` or `shutdown`.
    lifecycle: AsyncMutex<()>,
    /// Serializes durable exhaustion writes against operator resets. NEVER held
    /// with `mu` during I/O, and NEVER acquired by `stop` or `shutdown`.
    state_mu: AsyncMutex<()>,
    /// Cancelled by `begin_shutdown`.
    stopped: CancellationToken,
    mu: Mutex<Inner>,
}

impl Supervisor {
    /// Creates a new supervisor backed by `store` and `exec`.
    pub fn new(
        store: Arc<Store>,
        exec: Arc<executor::Service>,
        on_exhausted: Option<OnExhaustedCallback>,
    ) -> Arc<Self> {
        let exec_trait: Arc<dyn WorkerExecutor> = exec;
        Self::new_inner(store, exec_trait, on_exhausted)
    }

    fn new_inner(
        store: Arc<Store>,
        exec: Arc<dyn WorkerExecutor>,
        on_exhausted: Option<OnExhaustedCallback>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            store,
            exec,
            lifecycle: AsyncMutex::new(()),
            state_mu: AsyncMutex::new(()),
            stopped: CancellationToken::new(),
            mu: Mutex::new(Inner::new(on_exhausted)),
        })
    }

    fn arc_self(&self) -> Arc<Self> {
        self.self_weak
            .upgrade()
            .expect("Supervisor Arc dropped while executing method")
    }

    /// Spawns a worker supervision loop. Must be called with `self.mu` held and
    /// `!inner.closing` so every spawn is ordered before `shutdown`'s wait.
    fn launch_locked(&self, inner: &mut Inner, worker: WorkerLoop) {
        let sup = self.arc_self();
        let handle_id = inner.register_loop();
        let guard = LoopTaskGuard {
            sup: Arc::clone(&sup),
            handle_id,
        };
        let handle = tokio::spawn(async move {
            let _guard = guard;
            sup.run_worker_loop(worker.cancel, worker.def, worker.done_tx)
                .await;
        });
        inner.handles.insert(handle_id, handle);
    }

    /// Performs a full operator reload (ADR-25): clears stored exhaustion for
    /// all workers, lifts holds and settled markers, keeps unchanged running
    /// non-held non-retiring workers, stops and replaces changed/removed/held/
    /// retiring workers, and starts autostart workers.
    pub async fn reload(&self, defs: Vec<Definition>) -> Result<(), ExecutorError> {
        let _lc = self.lifecycle.lock().await;

        let mut desired: HashMap<String, Arc<Definition>> = HashMap::new();
        for d in defs {
            if d.kind == model::KIND_WORKER && d.is_enabled() && d.does_autostart() {
                desired.insert(d.name.clone(), Arc::new(d));
            }
        }

        {
            let mut inner = self.mu.lock();
            if inner.closing {
                return Err(ExecutorError::Shutdown);
            }
            if inner.root_cancel.is_none() {
                inner.root_cancel = Some(CancellationToken::new());
            }
        }

        if let Err(err) = self.reset_exhaustion("").await {
            if matches!(err, ExecutorError::Shutdown) {
                return Err(err);
            }
            // ADR-16: a database that cannot clear stored exhaustion must not
            // keep workers from starting. In-memory budgets were reset
            // regardless; the stale stored record is cleared on the next
            // successful reset.
            log_error!(
                "supervisor: clearing stored worker exhaustion failed; starting workers anyway",
                "error" => &err
            );
        }

        let waits: Vec<watch::Receiver<bool>> = {
            let mut inner = self.mu.lock();
            let mut waits = Vec::new();
            let active_names: Vec<String> = inner.worker_cancels.keys().cloned().collect();
            for name in active_names {
                let keep = desired.get(&name).is_some_and(|want| {
                    inner
                        .worker_defs
                        .get(&name)
                        .is_some_and(|cur| same_definition(cur, want))
                        && !inner.holds.get(&name).copied().unwrap_or(false)
                        && !inner.retiring.get(&name).copied().unwrap_or(false)
                });
                if keep {
                    desired.remove(&name);
                    continue;
                }
                inner.bump_restart(&name);
                inner.restart_defs.remove(&name);
                if let Some(cancel) = inner.worker_cancels.get(&name) {
                    cancel.cancel();
                }
                if let Some(done) = inner.worker_done.get(&name) {
                    waits.push(done.clone());
                }
            }
            let seq_names: Vec<String> = inner.restart_seq.keys().cloned().collect();
            for name in seq_names {
                let keep = desired.get(&name).is_some_and(|want| {
                    inner
                        .worker_defs
                        .get(&name)
                        .is_some_and(|cur| same_definition(cur, want))
                });
                if !keep {
                    inner.bump_restart(&name);
                    inner.restart_defs.remove(&name);
                }
            }
            waits
        };

        // Old workers may hold a long grace period. Shutdown abandons this wait
        // (it cancels every worker itself) instead of blocking behind it.
        for mut done_rx in waits {
            tokio::select! {
                biased;
                _ = self.stopped.cancelled() => return Err(ExecutorError::Shutdown),
                _ = done_rx.wait_for(|&done| done) => {}
            }
        }

        let mut inner = self.mu.lock();
        if inner.closing {
            return Err(ExecutorError::Shutdown);
        }
        inner.holds.clear();
        inner.settled.clear();
        for (_, d) in desired {
            let worker = inner.start_locked(d);
            self.launch_locked(&mut inner, worker);
        }
        Ok(())
    }

    /// Applies a registry edit quietly without performing an operator reset
    /// (ADR-25). Workers whose definition is unchanged are left exactly as they
    /// are: running ones (including manually started non-autostart workers)
    /// keep running, and workers stopped by an operator, finished under their
    /// restart policy, or exhausted stay down. Only new and changed autostart
    /// workers are started (lifting their own hold and exhaustion), and removed
    /// or disabled workers are stopped.
    pub async fn reconcile(&self, defs: Vec<Definition>) -> Result<(), ExecutorError> {
        let _lc = self.lifecycle.lock().await;

        let mut enabled: HashMap<String, Arc<Definition>> = HashMap::new();
        let mut desired: HashMap<String, Arc<Definition>> = HashMap::new();
        for d in defs {
            if d.kind == model::KIND_WORKER && d.is_enabled() {
                let d = Arc::new(d);
                if d.does_autostart() {
                    desired.insert(d.name.clone(), Arc::clone(&d));
                }
                enabled.insert(d.name.clone(), d);
            }
        }

        let waits: Vec<watch::Receiver<bool>> = {
            let mut inner = self.mu.lock();
            if inner.closing {
                return Err(ExecutorError::Shutdown);
            }
            if inner.root_cancel.is_none() {
                inner.root_cancel = Some(CancellationToken::new());
            }
            let mut waits = Vec::new();
            let active_names: Vec<String> = inner.worker_cancels.keys().cloned().collect();
            for name in active_names {
                // Keep unchanged running workers, including manually started
                // ones without autostart.
                if let Some(want) = enabled.get(&name) {
                    if inner
                        .worker_defs
                        .get(&name)
                        .is_some_and(|cur| same_definition(cur, want))
                    {
                        desired.remove(&name);
                        continue;
                    }
                }
                inner.bump_restart(&name);
                inner.restart_defs.remove(&name);
                if let Some(cancel) = inner.worker_cancels.get(&name) {
                    cancel.cancel();
                }
                if let Some(done) = inner.worker_done.get(&name) {
                    waits.push(done.clone());
                }
            }
            let seq_names: Vec<String> = inner.restart_seq.keys().cloned().collect();
            for name in seq_names {
                let Some(want) = enabled.get(&name) else {
                    inner.bump_restart(&name);
                    inner.restart_defs.remove(&name);
                    continue;
                };
                if inner
                    .worker_defs
                    .get(&name)
                    .is_some_and(|cur| !same_definition(cur, want))
                {
                    inner.bump_restart(&name);
                    inner.restart_defs.remove(&name);
                } else if inner
                    .restart_defs
                    .get(&name)
                    .is_some_and(|prev| !same_definition(prev, want))
                {
                    inner.bump_restart(&name);
                    inner.restart_defs.remove(&name);
                }
            }
            waits
        };

        for mut done_rx in waits {
            tokio::select! {
                biased;
                _ = self.stopped.cancelled() => return Err(ExecutorError::Shutdown),
                _ = done_rx.wait_for(|&done| done) => {}
            }
        }

        let start: Vec<Arc<Definition>> = {
            let mut inner = self.mu.lock();
            let stale_settled: Vec<String> = inner
                .settled
                .keys()
                .filter(|name| !enabled.contains_key(*name))
                .cloned()
                .collect();
            for name in stale_settled {
                inner.settled.remove(&name);
                inner.holds.remove(&name);
            }
            let mut to_start = Vec::new();
            for (_, d) in desired {
                if inner
                    .settled
                    .get(&d.name)
                    .is_some_and(|prev| same_definition(prev, &d))
                {
                    continue;
                }
                to_start.push(d);
            }
            to_start
        };

        for d in &start {
            if let Err(err) = self.reset_exhaustion(&d.name).await {
                if matches!(err, ExecutorError::Shutdown) {
                    return Err(err);
                }
                // ADR-16: a database that cannot clear stored exhaustion must
                // not keep a worker from starting.
                log_error!(
                    "supervisor: clearing stored worker exhaustion failed; starting the worker anyway",
                    "worker" => &d.name,
                    "error" => &err
                );
            }
        }

        let mut inner = self.mu.lock();
        if inner.closing {
            return Err(ExecutorError::Shutdown);
        }
        for d in start {
            let worker = inner.start_locked(d);
            self.launch_locked(&mut inner, worker);
        }
        Ok(())
    }

    /// Places an operator hold and stops the active run, if any. The hold
    /// suppresses automatic restarts (including under `restart = "always"`)
    /// until lifted by `start_definition`, `restart`, or `reload`.
    ///
    /// Never acquires `lifecycle` or `state_mu`.
    pub async fn stop(&self, name: &str) -> Result<(), ExecutorError> {
        let active_id = {
            let mut inner = self.mu.lock();
            inner.holds.insert(name.to_string(), true);
            inner.bump_restart(name);
            inner.restart_defs.remove(name);
            inner.active.get(name).cloned()
        };
        if let Some(id) = active_id {
            if !id.is_empty() {
                return self.exec.stop(&id).await;
            }
        }
        Ok(())
    }

    /// Durably clears worker exhaustion, lifts any operator hold, resets the
    /// failure counter, and launches the worker if not already running (or
    /// cancels a waiting restart backoff loop to start immediately).
    pub async fn start_definition(&self, d: Definition) -> Result<(), ExecutorError> {
        let _lc = self.lifecycle.lock().await;
        self.reset_exhaustion(&d.name).await?;
        {
            let mut inner = self.mu.lock();
            inner.bump_restart(&d.name);
            inner.restart_defs.remove(&d.name);
        }
        self.start_definition_locked(Arc::new(d)).await
    }

    /// Starts after the caller has durably reset exhaustion and holds
    /// `self.lifecycle`. Async `restart` completions call this directly without
    /// requiring a second metadata clear.
    async fn start_definition_locked(&self, d: Arc<Definition>) -> Result<(), ExecutorError> {
        let wait_done = {
            let mut inner = self.mu.lock();
            inner.holds.remove(&d.name);
            inner.failures.insert(d.name.clone(), 0);
            let reserved = inner.worker_cancels.contains_key(&d.name);
            let is_active = inner
                .active
                .get(&d.name)
                .is_some_and(|id| !id.is_empty());
            if reserved && !is_active {
                if let Some(cancel) = inner.worker_cancels.get(&d.name) {
                    cancel.cancel();
                }
                inner.worker_done.get(&d.name).cloned()
            } else {
                if !inner.closing
                    && inner.root_cancel.is_some()
                    && !reserved
                    && d.kind == model::KIND_WORKER
                    && d.is_enabled()
                {
                    let worker = inner.start_locked(d);
                    self.launch_locked(&mut inner, worker);
                }
                return Ok(());
            }
        };

        if let Some(mut done_rx) = wait_done {
            tokio::select! {
                biased;
                _ = self.stopped.cancelled() => return Err(ExecutorError::Shutdown),
                _ = done_rx.wait_for(|&done| done) => {}
            }
        }

        let mut inner = self.mu.lock();
        if !inner.closing
            && inner.root_cancel.is_some()
            && d.kind == model::KIND_WORKER
            && d.is_enabled()
        {
            let worker = inner.start_locked(d);
            self.launch_locked(&mut inner, worker);
        }
        Ok(())
    }

    /// Stops the current lifetime and starts its replacement only after the old
    /// supervision loop and process have fully completed.
    pub async fn restart(&self, d: Definition) -> Result<(), ExecutorError> {
        let _lc = self.lifecycle.lock().await;
        self.reset_exhaustion(&d.name).await?;

        let (done, cancel) = {
            let inner = self.mu.lock();
            if inner.closing {
                return Err(ExecutorError::Shutdown);
            }
            (
                inner.worker_done.get(&d.name).cloned(),
                inner.worker_cancels.get(&d.name).cloned(),
            )
        };

        if let Err(err) = self.stop(&d.name).await {
            if !matches!(err, ExecutorError::NotFound) {
                log_error!(
                    "stopping worker for restart failed",
                    "worker" => &d.name,
                    "error" => &err
                );
            }
        }
        if let Some(cancel) = cancel {
            cancel.cancel();
        }

        let d = Arc::new(d);
        let mut inner = self.mu.lock();
        if inner.closing {
            return Err(ExecutorError::Shutdown);
        }
        let epoch = inner.epoch(&d.name);
        let seq = inner.bump_restart(&d.name);
        inner.restart_defs.insert(d.name.clone(), Arc::clone(&d));

        let sup = self.arc_self();
        let handle_id = inner.register_loop();
        let guard = LoopTaskGuard {
            sup: Arc::clone(&sup),
            handle_id,
        };
        let handle = tokio::spawn(async move {
            let _guard = guard;
            if let Some(mut done_rx) = done {
                tokio::select! {
                    biased;
                    _ = sup.stopped.cancelled() => return,
                    _ = done_rx.wait_for(|&finished| finished) => {}
                }
            }
            let _lc = sup.lifecycle.lock().await;
            let current = {
                let mut inner = sup.mu.lock();
                let seq_matches = inner.restart_seq.get(&d.name).copied() == Some(seq);
                let current = !inner.closing && inner.epoch(&d.name) == epoch && seq_matches;
                if seq_matches {
                    inner.restart_defs.remove(&d.name);
                }
                current
            };
            if !current {
                // A newer stop/start/reconcile/reload owns this worker now.
                return;
            }
            let worker_name = d.name.clone();
            if let Err(err) = sup.start_definition_locked(d).await {
                log_error!(
                    "starting replacement worker failed",
                    "worker" => &worker_name,
                    "error" => &err
                );
            }
        });
        inner.handles.insert(handle_id, handle);
        Ok(())
    }

    /// Stops admission and cancels all supervision loops before the executor
    /// spends its shutdown budget. Never acquires `lifecycle` or `state_mu`.
    pub fn begin_shutdown(&self) {
        let root_cancel = {
            let mut inner = self.mu.lock();
            if !inner.closing {
                self.stopped.cancel();
            }
            inner.closing = true;
            inner.root_cancel.clone()
        };
        if let Some(cancel) = root_cancel {
            cancel.cancel();
        }
    }

    /// Stops supervision and waits for all worker loops (and pending restart
    /// replacements) to finish up to `timeout`, without waiting on `lifecycle`
    /// or `state_mu`.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), ExecutorError> {
        self.begin_shutdown();
        let mut rx = self.mu.lock().loops_zero_tx.subscribe();
        if *rx.borrow() {
            return Ok(());
        }
        let waited = tokio::time::timeout(timeout, rx.wait_for(|&zero| zero)).await;
        match waited {
            Ok(_) => Ok(()),
            Err(_) => Err(ExecutorError::Other(
                "supervisor shutdown timed out".to_string(),
            )),
        }
    }

    /// Returns a consistent snapshot of in-memory supervision states for one
    /// worker.
    pub fn state(&self, name: &str) -> State {
        self.mu.lock().state(name)
    }

    /// Returns a consistent snapshot of in-memory supervision states for the
    /// requested workers under a single lock acquisition.
    pub fn states(&self, names: &[String]) -> BTreeMap<String, State> {
        let inner = self.mu.lock();
        let mut states = BTreeMap::new();
        for name in names {
            states.insert(name.clone(), inner.state(name));
        }
        states
    }

    /// Combines volatile in-memory process state with durable worker exhaustion
    /// records from the database. Database errors are always returned, never
    /// hidden as a healthy/stopped worker.
    pub async fn read_states(&self, names: &[String]) -> Result<BTreeMap<String, State>, StoreError> {
        let st = Arc::clone(&self.store);
        let outcomes = tokio::task::spawn_blocking(move || st.worker_exhaustions())
            .await
            .map_err(|e| StoreError::Io(io::Error::other(format!("worker_exhaustions join: {e}"))))??;
        let mut states = self.states(names);
        for (name, state) in states.iter_mut() {
            if let Some(outcome) = outcomes.get(name) {
                if state.exhaustion.is_none() {
                    state.status = "exhausted".to_string();
                    state.exhaustion = Some(outcome.clone());
                    state.failures = outcome.attempts;
                }
            }
        }
        Ok(states)
    }

    // ========================================================================
    // Worker Loop
    // ========================================================================

    async fn run_worker_loop(
        self: Arc<Self>,
        worker_cancel: CancellationToken,
        d: Arc<Definition>,
        done_tx: watch::Sender<bool>,
    ) {
        let res =
            CatchUnwindFuture(AssertUnwindSafe(self.loop_body(&worker_cancel, &d))).await;
        if let Err(panic_msg) = res {
            log_error!(
                "worker supervision panicked",
                "worker" => &d.name,
                "error" => &panic_msg
            );
        }

        // Always perform Go's defer cleanup whether the loop returned normally
        // or unwound on panic.
        let active_id = self.mu.lock().active.get(&d.name).cloned();
        if let Some(id) = active_id {
            if !id.is_empty() {
                self.stop_run(&id).await;
                if let Some(mut done_rx) = self.exec.wait(&id) {
                    let _ = done_rx.wait_for(|&done| done).await;
                }
                let _ = self.exec.take_outcome(&id);
            }
        }
        {
            let mut inner = self.mu.lock();
            if !worker_cancel.is_cancelled() {
                // Ended on its own (operator stop, restart policy, exhaustion),
                // not replaced by reload/reconcile or shut down.
                inner.settled.insert(d.name.clone(), Arc::clone(&d));
            }
            inner.active.remove(&d.name);
            inner.worker_cancels.remove(&d.name);
            inner.worker_defs.remove(&d.name);
            inner.retiring.remove(&d.name);
            inner.worker_done.remove(&d.name);
        }
        done_tx.send_replace(true);
    }

    async fn loop_body(&self, worker_cancel: &CancellationToken, d: &Arc<Definition>) {
        let (_, hash_str) = match model::canonical_definition(d) {
            Ok(v) => v,
            Err(err) => {
                log_error!(
                    "supervisor: canonicalizing definition failed",
                    "worker" => &d.name,
                    "error" => &err
                );
                return;
            }
        };
        let hash: Arc<str> = Arc::from(hash_str);

        let mut last_run_id = String::new();
        loop {
            if worker_cancel.is_cancelled() || self.held(&d.name) {
                return;
            }
            let r = match self
                .exec
                .trigger(
                    worker_cancel.clone(),
                    Arc::clone(d),
                    Arc::clone(&hash),
                    "startup",
                    None,
                )
                .await
            {
                Ok(r) => {
                    if !r.id.is_empty() {
                        last_run_id = r.id.clone();
                    }
                    r
                }
                Err(err) => {
                    if worker_cancel.is_cancelled()
                        || matches!(err, ExecutorError::Shutdown)
                        || self.held(&d.name)
                    {
                        return;
                    }
                    log_error!(
                        "starting supervised worker failed",
                        "worker" => &d.name,
                        "run" => "",
                        "error" => &err
                    );
                    // Admission failures consume the failed-start budget.
                    if d.restart == "never"
                        || !self
                            .restart_after(
                                worker_cancel,
                                d,
                                false,
                                &last_run_id,
                                &format!("start_error: {err}"),
                            )
                            .await
                    {
                        return;
                    }
                    continue;
                }
            };

            let held = {
                let mut inner = self.mu.lock();
                inner.active.insert(d.name.clone(), r.id.clone());
                inner.holds.get(&d.name).copied().unwrap_or(false)
            };
            if held {
                self.stop_run(&r.id).await;
            }

            // Wait for process cleanup and the attempted terminal transition
            // strictly via event-driven watch wakeup (zero polling).
            if let Some(mut done_rx) = self.exec.wait(&r.id) {
                let cancelled = tokio::select! {
                    biased;
                    _ = worker_cancel.cancelled() => true,
                    _ = done_rx.wait_for(|&done| done) => false,
                };
                if cancelled {
                    self.stop_run(&r.id).await;
                    let _ = done_rx.wait_for(|&done| done).await;
                    let _ = self.exec.take_outcome(&r.id);
                    let mut inner = self.mu.lock();
                    if inner.active.get(&d.name).map(String::as_str) == Some(r.id.as_str()) {
                        inner.active.remove(&d.name);
                    }
                    return;
                }
            }

            {
                let mut inner = self.mu.lock();
                if inner.active.get(&d.name).map(String::as_str) == Some(r.id.as_str()) {
                    inner.active.remove(&d.name);
                }
            }

            // ADR-16: the executor's in-memory outcome decides the restart so
            // supervision never waits for a failing database. Only an
            // unexpectedly missing outcome falls back to the stored row.
            let (current, abandoned) = match self.exec.take_outcome(&r.id) {
                Some(outcome) => (outcome, false),
                None => match self.terminal_run(worker_cancel, &d.name, &r.id).await {
                    Ok(pair) => pair,
                    Err(()) => return, // cancelled while storage was unavailable
                },
            };

            if abandoned {
                // Explicit finalization-failure policy: the process is gone,
                // the stored row stayed nonterminal, and no finalizer owns it.
                // Count it as an unhealthy lifetime rather than silently
                // abandoning the worker.
                log_error!(
                    "worker run left nonterminal without a finalizer; applying restart policy as a failed lifetime",
                    "worker" => &d.name,
                    "run" => &r.id,
                    "status" => &current.status
                );
                if self.held(&d.name)
                    || d.restart == "never"
                    || !self
                        .restart_after(
                            worker_cancel,
                            d,
                            false,
                            &r.id,
                            "terminal persistence abandoned",
                        )
                        .await
                {
                    return;
                }
                continue;
            }

            if self.held(&d.name) {
                return;
            }
            if d.restart == "never"
                || (d.restart == "on-failure" && current.status == "succeeded")
            {
                return;
            }

            let healthy = current.status == "succeeded"
                || match (current.started_at, current.ended_at) {
                    (Some(started), Some(ended)) => {
                        ended.signed_duration_since(started)
                            >= chrono::Duration::seconds(d.healthy_after)
                    }
                    _ => false,
                };

            if !self
                .restart_after(
                    worker_cancel,
                    d,
                    healthy,
                    &current.id,
                    &current.end_reason,
                )
                .await
            {
                return;
            }
        }
    }

    /// Fallback waiting for a finished worker run to reach a terminal state in
    /// the database when `take_outcome` did not return an in-memory outcome.
    /// Samples `exec.finalizing` BEFORE reading `store.run` so a finalizer that
    /// just succeeded is never mistaken for an abandoned run.
    async fn terminal_run(
        &self,
        worker_cancel: &CancellationToken,
        name: &str,
        id: &str,
    ) -> Result<(Run, bool), ()> {
        let mut backoff = TERMINAL_POLL_MIN;
        loop {
            if worker_cancel.is_cancelled() {
                return Err(());
            }
            let finalizing = self.exec.finalizing(id);
            let st = Arc::clone(&self.store);
            let id_owned = id.to_string();
            let read_fut = tokio::task::spawn_blocking(move || st.run(&id_owned));
            let read_res = tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => return Err(()),
                res = read_fut => res,
            };
            match read_res {
                Ok(Ok(current)) if model::is_terminal(&current.status) => {
                    return Ok((current, false));
                }
                Ok(Ok(current)) if !finalizing => {
                    return Ok((current, true));
                }
                Ok(Ok(current)) => {
                    log_warn!(
                        "supervisor: worker run is awaiting background finalization; restart is deferred",
                        "worker" => name,
                        "run" => id,
                        "status" => &current.status,
                        "retry_in" => format!("{}ms", backoff.as_millis())
                    );
                }
                Ok(Err(read_err)) => {
                    if worker_cancel.is_cancelled() {
                        return Err(());
                    }
                    log_error!(
                        "supervisor: reading worker run failed; retrying",
                        "worker" => name,
                        "run" => id,
                        "retry_in" => format!("{}ms", backoff.as_millis()),
                        "error" => &read_err
                    );
                }
                Err(join_err) => {
                    if worker_cancel.is_cancelled() {
                        return Err(());
                    }
                    log_error!(
                        "supervisor: reading worker run failed; retrying",
                        "worker" => name,
                        "run" => id,
                        "retry_in" => format!("{}ms", backoff.as_millis()),
                        "error" => &join_err
                    );
                }
            }
            tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => return Err(()),
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(TERMINAL_POLL_MAX);
        }
    }

    /// Accounts for an admission failure or finished lifetime, decides between
    /// backoff, exhaustion, or fixed-delay restart, and sleeps for the delay.
    async fn restart_after(
        &self,
        worker_cancel: &CancellationToken,
        d: &Arc<Definition>,
        healthy: bool,
        last_run_id: &str,
        reason: &str,
    ) -> bool {
        let (failures, epoch) = {
            let mut inner = self.mu.lock();
            if worker_cancel.is_cancelled() {
                return false;
            }
            let entry = inner.failures.entry(d.name.clone()).or_insert(0);
            if healthy {
                *entry = 0;
            } else {
                *entry += 1;
            }
            let failures = *entry;
            let epoch = inner.epoch(&d.name);
            (failures, epoch)
        };

        if d.restart_backoff_max > 0 {
            // Backoff mode never retires: keep restarting with capped
            // exponential delay and log once when reaching max_restart_attempts.
            if failures == d.max_restart_attempts {
                log_warn!(
                    "supervisor: worker is crash looping; restarting with backoff",
                    "worker" => &d.name,
                    "failures" => failures,
                    "max_delay_s" => d.restart_backoff_max,
                    "reason" => reason
                );
            }
        } else if failures >= d.max_restart_attempts {
            if self
                .persist_exhaustion(worker_cancel, d, epoch, failures, last_run_id, reason)
                .await
            {
                let retire = {
                    let mut inner = self.mu.lock();
                    let retire = inner.epoch(&d.name) == epoch;
                    if retire {
                        inner.retiring.insert(d.name.clone(), true);
                    }
                    retire
                };
                if retire {
                    return false;
                }
            }
            // An operator reset won the race with the exhaustion write.
        }

        let delay = restart_delay(d, failures);
        if delay.is_zero() {
            tokio::task::yield_now().await;
            if worker_cancel.is_cancelled() {
                return false;
            }
        } else {
            tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => return false,
                _ = tokio::time::sleep(delay) => {}
            }
        }
        !self.held(&d.name)
    }

    async fn stop_run(&self, id: &str) {
        let closing = self.mu.lock().closing;
        if closing {
            self.exec.stop_for_shutdown(id);
            return;
        }
        if let Err(err) = self.exec.stop(id).await {
            if !matches!(err, ExecutorError::NotFound) {
                log_error!(
                    "stopping supervised worker failed",
                    "run" => id,
                    "error" => &err
                );
            }
        }
    }

    fn held(&self, name: &str) -> bool {
        self.mu.lock().holds.get(name).copied().unwrap_or(false)
    }

    // ========================================================================
    // Durable Exhaustion (ADR-14)
    // ========================================================================

    /// Commits a worker exhaustion clear before allowing a new lifecycle.
    /// `state_mu` serializes clears against `persist_exhaustion`; epochs
    /// invalidate any retrying old write.
    async fn reset_exhaustion(&self, name: &str) -> Result<(), ExecutorError> {
        let _state_guard = self.state_mu.lock().await;
        {
            if self.mu.lock().closing {
                return Err(ExecutorError::Shutdown);
            }
        }

        let st = Arc::clone(&self.store);
        let name_owned = name.to_string();
        let clear_fut = tokio::task::spawn_blocking(move || st.clear_worker_exhaustion(&name_owned));

        let clear_err: Option<ExecutorError> = tokio::select! {
            biased;
            _ = self.stopped.cancelled() => Some(ExecutorError::Shutdown),
            res = tokio::time::timeout(EXHAUSTION_WRITE_TIMEOUT, clear_fut) => {
                match res {
                    Ok(Ok(Ok(()))) => None,
                    Ok(Ok(Err(store_err))) => Some(ExecutorError::from(store_err)),
                    Ok(Err(join_err)) => Some(ExecutorError::Other(format!("clear_worker_exhaustion join: {join_err}"))),
                    Err(_) => Some(ExecutorError::Other("clearing worker exhaustion timed out".to_string())),
                }
            }
        };

        if let Some(err) = clear_err {
            if matches!(err, ExecutorError::Shutdown) || !name.is_empty() {
                return Err(err);
            }
            // Full reload reset: reset in-memory budgets even if the DB clear
            // failed (ADR-16); caller decides whether the error matters.
            let mut inner = self.mu.lock();
            inner.epoch_seq += 1;
            inner.epoch_base = inner.epoch_seq;
            inner.epochs.clear();
            inner.failures.clear();
            inner.exhausted.clear();
            inner.pending.clear();
            return Err(err);
        }

        let mut inner = self.mu.lock();
        inner.epoch_seq += 1;
        if name.is_empty() {
            inner.epoch_base = inner.epoch_seq;
            inner.epochs.clear();
            inner.failures.clear();
            inner.exhausted.clear();
            inner.pending.clear();
        } else {
            let seq = inner.epoch_seq;
            inner.epochs.insert(name.to_string(), seq);
            inner.failures.insert(name.to_string(), 0);
            inner.exhausted.remove(name);
            inner.pending.remove(name);
        }
        Ok(())
    }

    /// Retains required exhaustion evidence in this worker's existing loop when
    /// storage fails. No process slot, supervisor mutex, or extra task is held
    /// during retry backoff. Reset and shutdown interrupt it; `stop` never
    /// waits for it.
    async fn persist_exhaustion(
        &self,
        worker_cancel: &CancellationToken,
        d: &Arc<Definition>,
        epoch: u64,
        attempts: i64,
        last_run_id: &str,
        reason: &str,
    ) -> bool {
        let full_reason = format!("restart attempts exhausted after {attempts} failures: {reason}");
        let truncated_reason = truncate_utf8(&full_reason, MAX_EXHAUSTION_REASON_BYTES).to_string();
        let outcome = WorkerExhaustion {
            reason: truncated_reason,
            last_run_id: last_run_id.to_string(),
            attempts,
            revision: d.revision,
            at: Utc::now(),
        };

        let mut delay = EXHAUSTION_RETRY_MIN;
        loop {
            let state_guard = self.state_mu.lock().await;
            {
                let mut inner = self.mu.lock();
                if worker_cancel.is_cancelled() || inner.epoch(&d.name) != epoch {
                    drop(inner);
                    drop(state_guard);
                    return false;
                }
                inner.exhausted.insert(d.name.clone(), outcome.clone());
                inner.pending.insert(d.name.clone(), true);
            }

            let st = Arc::clone(&self.store);
            let d_write = Arc::clone(d);
            let outcome_write = outcome.clone();
            let write_fut = tokio::task::spawn_blocking(move || {
                st.save_worker_exhaustion(&d_write, &outcome_write)
            });

            let write_res = tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => PersistWriteResult::Cancelled,
                res = tokio::time::timeout(EXHAUSTION_WRITE_TIMEOUT, write_fut) => {
                    match res {
                        Ok(Ok(Ok(()))) => PersistWriteResult::Ok,
                        Ok(Ok(Err(StoreError::RevisionConflict))) => PersistWriteResult::Stale,
                        Ok(Ok(Err(err))) => PersistWriteResult::Err(err.to_string()),
                        Ok(Err(join_err)) => PersistWriteResult::Err(format!("save_worker_exhaustion join: {join_err}")),
                        Err(_) => PersistWriteResult::Err("save_worker_exhaustion timed out".to_string()),
                    }
                }
            };

            let stale = matches!(write_res, PersistWriteResult::Stale);
            if matches!(write_res, PersistWriteResult::Ok | PersistWriteResult::Stale) {
                let mut inner = self.mu.lock();
                inner.pending.remove(&d.name);
                if stale {
                    inner.exhausted.remove(&d.name);
                }
            }

            // Release `state_mu` BEFORE invoking `on_exhausted` or sleeping so
            // concurrent reloads/resets are never blocked behind alert hooks.
            drop(state_guard);

            if stale {
                // Replacement/reconcile owns the next lifecycle.
                return true;
            }

            match write_res {
                PersistWriteResult::Ok => {
                    log_warn!(
                        "worker restart attempts exhausted",
                        "worker" => &d.name,
                        "attempts" => attempts,
                        "last_run" => last_run_id
                    );
                    let on_exhausted = self.mu.lock().on_exhausted.clone();
                    if let Some(cb) = on_exhausted {
                        let d_cb = (**d).clone();
                        let outcome_cb = outcome.clone();
                        let worker_name = d.name.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Err(panic_err) = fault::call(|| {
                                cb(d_cb, outcome_cb);
                                Ok::<(), std::convert::Infallible>(())
                            }) {
                                log_error!(
                                    "worker exhaustion callback failed",
                                    "worker" => &worker_name,
                                    "error" => &panic_err
                                );
                            }
                        })
                        .await;
                    }
                    return true;
                }
                PersistWriteResult::Cancelled => return false,
                PersistWriteResult::Err(err_msg) => {
                    if worker_cancel.is_cancelled() {
                        return false;
                    }
                    log_error!(
                        "persisting worker exhaustion failed; retrying",
                        "worker" => &d.name,
                        "error" => &err_msg,
                        "retry_in" => format!("{}s", delay.as_secs())
                    );
                }
                PersistWriteResult::Stale => unreachable!(),
            }

            tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => return false,
                _ = tokio::time::sleep(delay) => {}
            }
            delay = (delay * 2).min(EXHAUSTION_RETRY_MAX);
        }
    }
}

// ============================================================================
// Pure Helpers
// ============================================================================

/// Returns `restart_delay`, doubled per consecutive unhealthy exit up to
/// `restart_backoff_max` when `restart_backoff_max > 0`.
fn restart_delay(d: &Definition, failures: i64) -> Duration {
    let mut delay = Duration::from_secs(d.restart_delay.max(0) as u64);
    let limit = Duration::from_secs(d.restart_backoff_max.max(0) as u64);
    if d.restart_backoff_max <= 0 || delay.is_zero() {
        return delay;
    }
    let mut i = 1i64;
    while i < failures && delay < limit {
        delay = delay.saturating_mul(2);
        i += 1;
    }
    delay.min(limit)
}

fn same_definition(a: &Definition, b: &Definition) -> bool {
    match (model::canonical_definition(a), model::canonical_definition(b)) {
        (Ok((_, ah)), Ok((_, bh))) => a.revision == b.revision && ah == bh,
        _ => false,
    }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut idx = max_bytes;
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    &s[..idx]
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::QueueOptions;
    use crate::logstore::Store as LogStore;
    use crate::sqlite;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tempfile::TempDir;

    fn setup() -> (TempDir, Arc<Store>, Arc<executor::Service>, Arc<Supervisor>) {
        let dir = TempDir::new().unwrap();
        let log_dir = dir.path().join("logs");
        let st = Store::open(dir.path(), sqlite::Options::default()).unwrap();
        let logs = LogStore::new(&log_dir).unwrap();
        let ex = executor::Service::new(
            Arc::clone(&st),
            logs,
            4,
            0,
            None,
            QueueOptions::default(),
        );
        let sup = Supervisor::new(Arc::clone(&st), Arc::clone(&ex), None);
        (dir, st, ex, sup)
    }

    fn worker_def(
        name: &str,
        argv: &[&str],
        healthy_after: i64,
        attempts: i64,
    ) -> Definition {
        Definition {
            name: name.to_string(),
            kind: model::KIND_WORKER.to_string(),
            enabled: Some(true),
            argv: Some(argv.iter().map(|s| (*s).to_string()).collect()),
            shell: "/bin/sh".to_string(),
            timeout: 0,
            grace: 0,
            success_codes: Some(vec![0]),
            restart: "always".to_string(),
            restart_delay: 1,
            healthy_after,
            max_restart_attempts: attempts,
            timezone: "UTC".to_string(),
            on_overlap: "skip".to_string(),
            catch_up: "none".to_string(),
            ..Default::default()
        }
    }

    fn run_count(st: &Store, name: &str) -> usize {
        st.runs(name, 100).unwrap().len()
    }

    async fn wait_until<F: FnMut() -> bool>(timeout: Duration, desc: &str, mut cond: F) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !cond() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for: {desc}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // ---- Fake executors matching Go's supervisor tests ----

    struct InstantExecutor {
        store: Arc<Store>,
        status: String,
        starts: AtomicUsize,
        limit: usize,
        cancel: Option<CancellationToken>,
        end_reason: String,
    }

    impl InstantExecutor {
        fn new(
            store: Arc<Store>,
            status: &str,
            limit: usize,
            cancel: Option<CancellationToken>,
        ) -> Arc<Self> {
            Arc::new(Self {
                store,
                status: status.to_string(),
                starts: AtomicUsize::new(0),
                limit,
                cancel,
                end_reason: String::new(),
            })
        }

        fn start_count(&self) -> usize {
            self.starts.load(Ordering::SeqCst)
        }
    }

    impl WorkerExecutor for InstantExecutor {
        fn trigger<'a>(
            &'a self,
            _cancel: CancellationToken,
            d: Arc<Definition>,
            hash: Arc<str>,
            trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            Box::pin(async move {
                let n = self.starts.fetch_add(1, Ordering::SeqCst) + 1;
                let now = Utc::now();
                let r = Run {
                    id: format!("instant-{n}"),
                    definition_id: d.id,
                    job: d.name.clone(),
                    kind: d.kind.clone(),
                    status: self.status.clone(),
                    end_reason: self.end_reason.clone(),
                    queued_at: now,
                    ended_at: Some(now),
                    trigger: trigger.to_string(),
                    definition_hash: hash.to_string(),
                    ..Default::default()
                };
                let st = Arc::clone(&self.store);
                let r_db = r.clone();
                let res = tokio::task::spawn_blocking(move || st.create_run(&r_db))
                    .await
                    .unwrap();
                if self.limit > 0 && n == self.limit {
                    if let Some(ref c) = self.cancel {
                        c.cancel();
                    }
                }
                res.map_err(ExecutorError::from)?;
                Ok(r)
            })
        }

        fn wait(&self, _run_id: &str) -> Option<watch::Receiver<bool>> {
            None
        }

        fn take_outcome(&self, _run_id: &str) -> Option<Run> {
            None
        }

        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }

        fn stop<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            Box::pin(async { Ok(()) })
        }

        fn stop_for_shutdown(&self, _run_id: &str) -> bool {
            false
        }
    }

    struct BlockingExecutor {
        started_tx: tokio::sync::mpsc::UnboundedSender<Definition>,
    }

    impl BlockingExecutor {
        fn new() -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<Definition>) {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            (Arc::new(Self { started_tx: tx }), rx)
        }
    }

    impl WorkerExecutor for BlockingExecutor {
        fn trigger<'a>(
            &'a self,
            cancel: CancellationToken,
            d: Arc<Definition>,
            _hash: Arc<str>,
            _trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            Box::pin(async move {
                let _ = self.started_tx.send((*d).clone());
                cancel.cancelled().await;
                Err(ExecutorError::Other("cancelled".to_string()))
            })
        }

        fn wait(&self, _run_id: &str) -> Option<watch::Receiver<bool>> {
            None
        }
        fn take_outcome(&self, _run_id: &str) -> Option<Run> {
            None
        }
        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }
        fn stop<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop_for_shutdown(&self, _run_id: &str) -> bool {
            false
        }
    }

    struct GatedExecutor {
        started_tx: tokio::sync::mpsc::UnboundedSender<Definition>,
        first: AtomicBool,
        release: CancellationToken,
    }

    impl GatedExecutor {
        fn new() -> (
            Arc<Self>,
            tokio::sync::mpsc::UnboundedReceiver<Definition>,
            CancellationToken,
        ) {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let release = CancellationToken::new();
            (
                Arc::new(Self {
                    started_tx: tx,
                    first: AtomicBool::new(false),
                    release: release.clone(),
                }),
                rx,
                release,
            )
        }
    }

    impl WorkerExecutor for GatedExecutor {
        fn trigger<'a>(
            &'a self,
            cancel: CancellationToken,
            d: Arc<Definition>,
            _hash: Arc<str>,
            _trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            Box::pin(async move {
                let is_first = !self.first.swap(true, Ordering::SeqCst);
                let _ = self.started_tx.send((*d).clone());
                cancel.cancelled().await;
                if is_first {
                    self.release.cancelled().await;
                }
                Err(ExecutorError::Other("cancelled".to_string()))
            })
        }

        fn wait(&self, _run_id: &str) -> Option<watch::Receiver<bool>> {
            None
        }
        fn take_outcome(&self, _run_id: &str) -> Option<Run> {
            None
        }
        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }
        fn stop<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            Box::pin(async { Ok(()) })
        }
        fn stop_for_shutdown(&self, _run_id: &str) -> bool {
            false
        }
    }

    struct GraceExecutor {
        mu: Mutex<GraceInner>,
        started_tx: tokio::sync::mpsc::UnboundedSender<()>,
        stopped_tx: tokio::sync::mpsc::UnboundedSender<()>,
        release: CancellationToken,
    }

    struct GraceInner {
        starts: usize,
        dones: HashMap<String, watch::Sender<bool>>,
    }

    impl GraceExecutor {
        fn new() -> (
            Arc<Self>,
            tokio::sync::mpsc::UnboundedReceiver<()>,
            tokio::sync::mpsc::UnboundedReceiver<()>,
            CancellationToken,
        ) {
            let (stx, srx) = tokio::sync::mpsc::unbounded_channel();
            let (etx, erx) = tokio::sync::mpsc::unbounded_channel();
            let release = CancellationToken::new();
            (
                Arc::new(Self {
                    mu: Mutex::new(GraceInner {
                        starts: 0,
                        dones: HashMap::new(),
                    }),
                    started_tx: stx,
                    stopped_tx: etx,
                    release: release.clone(),
                }),
                srx,
                erx,
                release,
            )
        }

        fn start_count(&self) -> usize {
            self.mu.lock().starts
        }
    }

    impl WorkerExecutor for GraceExecutor {
        fn trigger<'a>(
            &'a self,
            _cancel: CancellationToken,
            d: Arc<Definition>,
            hash: Arc<str>,
            trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            Box::pin(async move {
                let id = {
                    let mut inner = self.mu.lock();
                    inner.starts += 1;
                    let id = format!("grace-{}", inner.starts);
                    let (tx, _rx) = watch::channel(false);
                    inner.dones.insert(id.clone(), tx);
                    id
                };
                let _ = self.started_tx.send(());
                Ok(Run {
                    id,
                    definition_id: d.id,
                    job: d.name.clone(),
                    kind: d.kind.clone(),
                    status: "running".to_string(),
                    trigger: trigger.to_string(),
                    definition_hash: hash.to_string(),
                    ..Default::default()
                })
            })
        }

        fn wait(&self, run_id: &str) -> Option<watch::Receiver<bool>> {
            self.mu
                .lock()
                .dones
                .get(run_id)
                .map(watch::Sender::subscribe)
        }

        fn take_outcome(&self, run_id: &str) -> Option<Run> {
            Some(Run {
                id: run_id.to_string(),
                status: "stopped".to_string(),
                ..Default::default()
            })
        }

        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }

        fn stop<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            let done_tx = self.mu.lock().dones.remove(run_id);
            let release = self.release.clone();
            if let Some(tx) = done_tx {
                let _ = self.stopped_tx.send(());
                tokio::spawn(async move {
                    release.cancelled().await;
                    tx.send_replace(true);
                });
            }
            Box::pin(async { Ok(()) })
        }

        fn stop_for_shutdown(&self, run_id: &str) -> bool {
            let done_tx = self.mu.lock().dones.remove(run_id);
            let release = self.release.clone();
            if let Some(tx) = done_tx {
                let _ = self.stopped_tx.send(());
                tokio::spawn(async move {
                    release.cancelled().await;
                    tx.send_replace(true);
                });
            }
            true
        }
    }

    struct RunningExecutor {
        started_tx: watch::Sender<bool>,
        done_tx: watch::Sender<bool>,
        stops: Mutex<Vec<String>>,
    }

    impl RunningExecutor {
        fn new() -> Arc<Self> {
            let (started_tx, _) = watch::channel(false);
            let (done_tx, _) = watch::channel(false);
            Arc::new(Self {
                started_tx,
                done_tx,
                stops: Mutex::new(Vec::new()),
            })
        }

        fn record(&self, kind: &str) {
            self.stops.lock().push(kind.to_string());
            self.done_tx.send_replace(true);
        }
    }

    impl WorkerExecutor for RunningExecutor {
        fn trigger<'a>(
            &'a self,
            _cancel: CancellationToken,
            d: Arc<Definition>,
            _hash: Arc<str>,
            _trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            self.started_tx.send_replace(true);
            Box::pin(async move {
                Ok(Run {
                    id: "run-1".to_string(),
                    job: d.name.clone(),
                    status: "running".to_string(),
                    ..Default::default()
                })
            })
        }

        fn wait(&self, _run_id: &str) -> Option<watch::Receiver<bool>> {
            Some(self.done_tx.subscribe())
        }

        fn take_outcome(&self, _run_id: &str) -> Option<Run> {
            None
        }

        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }

        fn stop<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            self.record("stop");
            Box::pin(async { Ok(()) })
        }

        fn stop_for_shutdown(&self, _run_id: &str) -> bool {
            self.record("shutdown");
            true
        }
    }

    /// Fake executor returning scripted outcomes with configurable started/ended
    /// durations for testing `healthy_after` and restart policies deterministically.
    struct ScriptedExecutor {
        outcomes: Mutex<std::collections::VecDeque<Run>>,
        starts: AtomicUsize,
        cancel_after: Option<(usize, CancellationToken)>,
    }

    impl ScriptedExecutor {
        fn new(outcomes: Vec<Run>, cancel_after: Option<(usize, CancellationToken)>) -> Arc<Self> {
            Arc::new(Self {
                outcomes: Mutex::new(outcomes.into()),
                starts: AtomicUsize::new(0),
                cancel_after,
            })
        }

        fn start_count(&self) -> usize {
            self.starts.load(Ordering::SeqCst)
        }
    }

    impl WorkerExecutor for ScriptedExecutor {
        fn trigger<'a>(
            &'a self,
            _cancel: CancellationToken,
            d: Arc<Definition>,
            _hash: Arc<str>,
            _trigger: &'a str,
            _scheduled: Option<DateTime<Utc>>,
        ) -> BoxFuture<'a, Result<Run, ExecutorError>> {
            Box::pin(async move {
                let n = self.starts.fetch_add(1, Ordering::SeqCst) + 1;
                if let Some((limit, ref tok)) = self.cancel_after {
                    if n >= limit {
                        tok.cancel();
                    }
                }
                Ok(Run {
                    id: format!("scripted-{n}"),
                    job: d.name.clone(),
                    kind: d.kind.clone(),
                    status: "running".to_string(),
                    ..Default::default()
                })
            })
        }

        fn wait(&self, _run_id: &str) -> Option<watch::Receiver<bool>> {
            None
        }

        fn take_outcome(&self, run_id: &str) -> Option<Run> {
            let mut q = self.outcomes.lock();
            let mut r = q.pop_front().unwrap_or_else(|| Run {
                status: "failed".to_string(),
                ..Default::default()
            });
            r.id = run_id.to_string();
            Some(r)
        }

        fn finalizing(&self, _run_id: &str) -> bool {
            false
        }

        fn stop<'a>(&'a self, _run_id: &'a str) -> BoxFuture<'a, Result<(), ExecutorError>> {
            Box::pin(async { Ok(()) })
        }

        fn stop_for_shutdown(&self, _run_id: &str) -> bool {
            false
        }
    }

    // ---- Tests ----

    #[test]
    fn test_state_json_serialization() {
        let stopped = State {
            held: false,
            active: false,
            failures: 0,
            status: "stopped".to_string(),
            exhaustion: None,
            exhaustion_pending: false,
        };
        assert_eq!(
            model::to_go_json_string(&stopped).unwrap(),
            r#"{"held":false,"active":false,"failures":0,"status":"stopped"}"#
        );

        let ex = WorkerExhaustion {
            reason: "restart attempts exhausted after 3 failures: exit_nonzero".to_string(),
            last_run_id: "r-3".to_string(),
            attempts: 3,
            revision: 1,
            at: model::zero_utc(),
        };
        let exhausted = State {
            held: false,
            active: false,
            failures: 3,
            status: "exhausted".to_string(),
            exhaustion: Some(ex.clone()),
            exhaustion_pending: false,
        };
        let j = model::to_go_json_string(&exhausted).unwrap();
        assert!(!j.contains("exhaustion_pending"), "got {j}");
        assert!(j.contains("\"exhaustion\":{"), "got {j}");

        let pending = State {
            exhaustion_pending: true,
            ..exhausted
        };
        let j2 = model::to_go_json_string(&pending).unwrap();
        assert!(j2.contains("\"exhaustion_pending\":true"), "got {j2}");
    }

    #[test]
    fn test_restart_delay_doubles_up_to_cap() {
        let mut d = Definition {
            restart_delay: 2,
            ..Default::default()
        };
        assert_eq!(restart_delay(&d, 10), Duration::from_secs(2));

        d.restart_backoff_max = 30;
        for (failures, want_secs) in [
            (0, 2),
            (1, 2),
            (2, 4),
            (3, 8),
            (4, 16),
            (5, 30),
            (1000, 30),
        ] {
            assert_eq!(
                restart_delay(&d, failures),
                Duration::from_secs(want_secs),
                "failures={failures}"
            );
        }

        // Zero restart_delay stays zero without spinning.
        d.restart_delay = 0;
        assert_eq!(restart_delay(&d, 1000), Duration::ZERO);
    }

    #[tokio::test]
    async fn test_worker_goes_fatal_after_consecutive_unhealthy_starts() {
        let (_dir, st, ex, sup) = setup();
        let def = worker_def("flappy", &["/bin/false"], 3600, 3);
        st.put_definition(def, 0, "test").unwrap();
        let defs = st.definitions().unwrap();

        sup.reload(defs).await.unwrap();
        wait_until(Duration::from_secs(8), "3 runs", || {
            run_count(&st, "flappy") >= 3
        })
        .await;
        assert_eq!(run_count(&st, "flappy"), 3);

        // Fatal: no further restarts after backoff window passes.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(run_count(&st, "flappy"), 3);
        assert_eq!(sup.state("flappy").status, "exhausted");

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_healthy_after_resets_crash_counter() {
        let (_dir, st, _ex, _) = setup();
        let mut d = worker_def("healthy-reset", &["/bin/false"], 10, 2);
        d.restart_delay = 0;
        let d = st.put_definition(d, 0, "test").unwrap();

        let now = Utc::now();
        let short_fail = Run {
            status: "failed".to_string(),
            end_reason: "exit_nonzero".to_string(),
            started_at: Some(now),
            ended_at: Some(now + chrono::Duration::seconds(1)),
            ..Default::default()
        };
        let long_fail = Run {
            status: "failed".to_string(),
            end_reason: "exit_nonzero".to_string(),
            started_at: Some(now),
            ended_at: Some(now + chrono::Duration::seconds(15)),
            ..Default::default()
        };

        // Sequence: short fail (failures=1) -> long fail >= healthy_after (failures=0!)
        // -> short fail (failures=1) -> short fail (failures=2 -> exhausted!).
        // Total starts must be 4, not 2!
        let fake = ScriptedExecutor::new(
            vec![
                short_fail.clone(),
                long_fail,
                short_fail.clone(),
                short_fail,
            ],
            None,
        );
        let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
        let cancel = CancellationToken::new();
        sup.loop_body(&cancel, &Arc::new(d.clone())).await;

        assert_eq!(
            fake.start_count(),
            4,
            "healthy_after lifetime must reset consecutive failure counter"
        );
        assert_eq!(sup.state(&d.name).status, "exhausted");
        assert_eq!(sup.state(&d.name).failures, 2);
    }

    #[tokio::test]
    async fn test_restart_policies_always_on_failure_never() {
        // 1. restart = "never" exits after 1 failed run.
        {
            let (_dir, st, _ex, _) = setup();
            let mut d = worker_def("p-never", &["/bin/false"], 30, 5);
            d.restart = "never".to_string();
            d.restart_delay = 0;
            let d = st.put_definition(d, 0, "test").unwrap();
            let fake = InstantExecutor::new(Arc::clone(&st), "failed", 0, None);
            let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
            let cancel = CancellationToken::new();
            sup.loop_body(&cancel, &Arc::new(d.clone())).await;
            assert_eq!(fake.start_count(), 1);
            assert_eq!(sup.state(&d.name).failures, 0);
        }

        // 2. restart = "on-failure" stops on succeeded, restarts on failed.
        {
            let (_dir, st, _ex, _) = setup();
            let mut d = worker_def("p-onfail", &["/bin/true"], 30, 5);
            d.restart = "on-failure".to_string();
            d.restart_delay = 0;
            let d = st.put_definition(d, 0, "test").unwrap();
            let fake = ScriptedExecutor::new(
                vec![
                    Run {
                        status: "failed".to_string(),
                        ..Default::default()
                    },
                    Run {
                        status: "succeeded".to_string(),
                        ..Default::default()
                    },
                ],
                None,
            );
            let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
            let cancel = CancellationToken::new();
            sup.loop_body(&cancel, &Arc::new(d.clone())).await;
            assert_eq!(fake.start_count(), 2);
        }

        // 3. restart = "always" keeps restarting on succeeded without consuming budget.
        for status in ["succeeded", "failed"] {
            let (_dir, st, _ex, _) = setup();
            let cancel = CancellationToken::new();
            let fake = InstantExecutor::new(Arc::clone(&st), status, 8, Some(cancel.clone()));
            let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
            let mut d = worker_def("instant", &["/bin/true"], 30, 3);
            d.restart_delay = 0;
            let d = st.put_definition(d, 0, "test").unwrap();
            sup.loop_body(&cancel, &Arc::new(d.clone())).await;
            let want = if status == "succeeded" { 8 } else { 3 };
            assert_eq!(fake.start_count(), want, "status={status}");
            if status == "succeeded" {
                assert_eq!(sup.state(&d.name).failures, 0);
            }
        }
    }

    #[tokio::test]
    async fn test_operator_hold_prevents_always_restart_and_start_lifts_hold() {
        let (_dir, st, ex, sup) = setup();
        let def = worker_def("sleeper", &["/bin/sleep", "30"], 0, 5);
        st.put_definition(def, 0, "test").unwrap();
        let defs = st.definitions().unwrap();

        sup.reload(defs).await.unwrap();
        wait_until(Duration::from_secs(6), "sleeper active", || {
            run_count(&st, "sleeper") >= 1 && sup.state("sleeper").active
        })
        .await;

        sup.stop("sleeper").await.unwrap();
        wait_until(Duration::from_secs(5), "sleeper stopped", || {
            !sup.state("sleeper").active
        })
        .await;
        tokio::time::sleep(Duration::from_millis(600)).await;

        let runs = st.runs("sleeper", 10).unwrap();
        assert_eq!(runs.len(), 1, "hold was ignored");
        assert_eq!(runs[0].status, "stopped");
        assert!(sup.state("sleeper").held);
        assert_eq!(sup.state("sleeper").status, "held");

        // Manual start lifts the hold and restarts the worker.
        let (stored, _) = st.definition("sleeper").unwrap();
        sup.start_definition(stored).await.unwrap();
        wait_until(Duration::from_secs(5), "manual start restarted", || {
            run_count(&st, "sleeper") >= 2
        })
        .await;
        assert_eq!(run_count(&st, "sleeper"), 2);

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_backoff_worker_is_not_retired() {
        let (_dir, st, ex, sup) = setup();
        let mut def = worker_def("looping", &["/bin/false"], 3600, 2);
        def.restart_backoff_max = 1;
        st.put_definition(def, 0, "test").unwrap();
        let defs = st.definitions().unwrap();

        sup.reload(defs).await.unwrap();
        wait_until(Duration::from_secs(8), "4 backoff runs", || {
            run_count(&st, "looping") >= 4
        })
        .await;
        assert!(run_count(&st, "looping") >= 4);
        let ex_map = st.worker_exhaustions().unwrap();
        assert!(
            ex_map.is_empty(),
            "exhaustion must not be recorded in backoff mode: {ex_map:?}"
        );

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_exhaustion_persists_notifies_and_clears() {
        let (_dir, st, ex, _) = setup();
        let mut d = worker_def("fatal", &["/bin/false"], 30, 3);
        d.restart_delay = 0;
        let d = st.put_definition(d, 0, "test").unwrap();

        let fake = InstantExecutor::new(Arc::clone(&st), "failed", 0, None);
        let events = Arc::new(AtomicUsize::new(0));
        let st_cb = Arc::clone(&st);
        let events_cb = Arc::clone(&events);
        let d_name = d.name.clone();
        let cb: OnExhaustedCallback = Arc::new(move |def, outcome| {
            events_cb.fetch_add(1, Ordering::SeqCst);
            let saved = st_cb.worker_exhaustions().unwrap();
            assert_eq!(
                saved.get(&d_name).map(|o| o.last_run_id.as_str()),
                Some(outcome.last_run_id.as_str()),
                "notification must not precede persistence"
            );
            assert_eq!(def.name, d_name);
            assert_eq!(outcome.attempts, 3);
        });

        let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), Some(cb));
        let cancel = CancellationToken::new();
        sup.loop_body(&cancel, &Arc::new(d.clone())).await;

        assert_eq!(events.load(Ordering::SeqCst), 1);
        assert_eq!(fake.start_count(), 3);

        // Fresh supervisor with zero memory state reads durable exhaustion.
        let fresh = Supervisor::new(Arc::clone(&st), Arc::clone(&ex), None);
        let states = fresh.read_states(&[d.name.clone()]).await.unwrap();
        let s = &states[&d.name];
        assert_eq!(s.status, "exhausted");
        assert_eq!(s.failures, 3);
        let outcome = s.exhaustion.as_ref().expect("missing exhaustion");
        assert_eq!(outcome.last_run_id, "instant-3");
        assert!(!outcome.reason.is_empty());

        // StartDefinition durably clears exhaustion.
        sup.start_definition(d.clone()).await.unwrap();
        assert!(st.worker_exhaustions().unwrap().is_empty());
        assert!(sup.state(&d.name).exhaustion.is_none());
    }

    #[tokio::test]
    async fn test_failed_clear_preserves_exhaustion() {
        let (_dir, st, _ex, sup) = setup();
        let d = worker_def("clear-failure", &["/bin/false"], 30, 3);
        let d = st.put_definition(d, 0, "test").unwrap();

        let cancel = CancellationToken::new();
        let d_arc = Arc::new(d.clone());
        assert!(
            sup.persist_exhaustion(&cancel, &d_arc, 0, 3, "", "start_error")
                .await
        );
        st.close().unwrap();

        assert!(
            sup.start_definition(d.clone()).await.is_err(),
            "start accepted without durable clear"
        );
        assert_eq!(
            sup.state(&d.name).status,
            "exhausted",
            "failed clear lost evidence"
        );
    }

    #[tokio::test]
    async fn test_old_exhaustion_cannot_undo_reset() {
        let (_dir, st, _ex, sup) = setup();
        let d = worker_def("fatal", &["/bin/false"], 30, 3);
        let d = Arc::new(st.put_definition(d, 0, "test").unwrap());

        let old_epoch = sup.mu.lock().epoch(&d.name);
        sup.reset_exhaustion(&d.name).await.unwrap();

        let cancel = CancellationToken::new();
        assert!(
            !sup.persist_exhaustion(&cancel, &d, old_epoch, 3, "", "start_error")
                .await,
            "stale write accepted"
        );
        assert!(st.worker_exhaustions().unwrap().is_empty());

        let cur_epoch = sup.mu.lock().epoch(&d.name);
        cancel.cancel();
        assert!(
            !sup.persist_exhaustion(&cancel, &d, cur_epoch, 3, "", "start_error")
                .await,
            "cancelled write accepted"
        );
    }

    #[tokio::test]
    async fn test_reload_clears_persisted_dormant_exhaustion() {
        let (_dir, st, ex, sup) = setup();
        let mut d = worker_def("fatal", &["/bin/false"], 30, 3);
        d.autostart = Some(false);
        let d = st.put_definition(d, 0, "test").unwrap();

        let cancel = CancellationToken::new();
        assert!(
            sup.persist_exhaustion(&cancel, &Arc::new(d.clone()), 0, 3, "", "start_error")
                .await
        );
        sup.reload(vec![d]).await.unwrap();
        assert!(
            st.worker_exhaustions().unwrap().is_empty(),
            "reload retained persisted exhaustion for dormant worker"
        );

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_reload_during_exhaustion_notification_restarts() {
        let (_dir, st, _ex, _) = setup();
        let mut d = worker_def("reset-at-exhaustion", &["/bin/false"], 30, 1);
        d.restart_delay = 0;
        let d = st.put_definition(d, 0, "test").unwrap();

        let fake = InstantExecutor::new(Arc::clone(&st), "failed", 0, None);
        let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let first = Arc::new(AtomicBool::new(true));

        let cb: OnExhaustedCallback = Arc::new(move |_def, _outcome| {
            let _ = event_tx.send(());
            if first.swap(false, Ordering::SeqCst) {
                if let Some(rx) = release_rx.lock().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
            }
        });
        let sup = Supervisor::new_inner(Arc::clone(&st), fake, Some(cb));

        sup.reload(vec![d.clone()]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("first exhaustion missing");

        sup.reload(vec![d.clone()]).await.unwrap();
        let _ = release_tx.send(());

        tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("reload lost worker while exhausted loop was leaving");

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_reload_discards_old_reset_names_without_reusing_epochs() {
        let (_dir, _st, _ex, sup) = setup();
        sup.reset_exhaustion("removed-worker").await.unwrap();
        let old = sup.mu.lock().epoch("removed-worker");

        sup.reset_exhaustion("").await.unwrap();
        {
            let inner = sup.mu.lock();
            assert!(inner.epochs.is_empty());
            assert_ne!(inner.epoch("removed-worker"), old);
        }

        let base = sup.mu.lock().epoch("unrelated-worker");
        sup.reset_exhaustion("new-worker").await.unwrap();
        assert_eq!(sup.mu.lock().epoch("unrelated-worker"), base);
    }

    #[tokio::test]
    async fn test_reload_replaces_retiring_loop() {
        let (_dir, st, _ex, _) = setup();
        let (fake, mut started_rx) = BlockingExecutor::new();
        let sup = Supervisor::new_inner(Arc::clone(&st), fake, None);
        let d = worker_def("retiring", &["/bin/false"], 30, 3);

        sup.reload(vec![d.clone()]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .unwrap()
            .unwrap();

        sup.mu.lock().retiring.insert(d.name.clone(), true);
        sup.reload(vec![d]).await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .expect("retiring loop was retained")
            .unwrap();

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_exhaustion_retries_storage_without_restarting() {
        let (dir, st, _ex, _) = setup();
        let mut d = worker_def("storage-failure", &["/bin/false"], 30, 1);
        d.restart_delay = 0;
        let d = st.put_definition(d, 0, "test").unwrap();

        let db_path = dir.path().join("minicrond.db");
        let saboteur = rusqlite::Connection::open(&db_path).unwrap();
        saboteur
            .execute_batch(
                "CREATE TRIGGER reject_exhaustion BEFORE INSERT ON meta \
                 WHEN NEW.key LIKE 'worker_exhaustion:%' \
                 BEGIN SELECT RAISE(ABORT, 'injected exhaustion failure'); END;",
            )
            .unwrap();

        let fake = InstantExecutor::new(Arc::clone(&st), "failed", 0, None);
        let (notified_tx, mut notified_rx) = tokio::sync::mpsc::unbounded_channel();
        let cb: OnExhaustedCallback = Arc::new(move |_def, outcome| {
            let _ = notified_tx.send(outcome);
        });
        let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), Some(cb));

        let cancel = CancellationToken::new();
        let sup_loop = Arc::clone(&sup);
        let cancel_loop = cancel.clone();
        let d_loop = Arc::new(d.clone());
        let handle = tokio::spawn(async move {
            sup_loop.loop_body(&cancel_loop, &d_loop).await;
        });

        wait_until(Duration::from_secs(5), "exhaustion_pending", || {
            sup.state(&d.name).exhaustion_pending
        })
        .await;
        assert!(
            notified_rx.try_recv().is_err(),
            "alert fired before persistence"
        );

        saboteur
            .execute_batch("DROP TRIGGER reject_exhaustion;")
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), notified_rx.recv())
            .await
            .expect("no alert after storage recovery")
            .unwrap();
        handle.await.unwrap();

        assert_eq!(fake.start_count(), 1);
        assert!(!sup.state(&d.name).exhaustion_pending);
        assert_eq!(sup.state(&d.name).status, "exhausted");
    }

    #[tokio::test]
    async fn test_reconcile_leaves_unchanged_workers_alone() {
        let (_dir, st, ex, sup) = setup();
        let held = worker_def("held", &["/bin/sleep", "30"], 0, 5);
        let mut oneshot = worker_def("oneshot", &["/bin/true"], 0, 5);
        oneshot.restart = "never".to_string();
        let crasher = worker_def("crasher", &["/bin/false"], 5, 2);
        for d in [held, oneshot, crasher] {
            st.put_definition(d, 0, "test").unwrap();
        }

        sup.reload(st.definitions().unwrap()).await.unwrap();
        wait_until(Duration::from_secs(10), "held started", || {
            sup.state("held").active
        })
        .await;
        sup.stop("held").await.unwrap();

        wait_until(Duration::from_secs(10), "workers settled", || {
            !sup.state("held").active
                && sup.state("crasher").status == "exhausted"
                && run_count(&st, "oneshot") == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let before_held = run_count(&st, "held");
        let before_oneshot = run_count(&st, "oneshot");
        let before_crasher = run_count(&st, "crasher");

        // Save an unrelated job and reconcile.
        let job = Definition {
            name: "unrelated".to_string(),
            kind: model::KIND_JOB.to_string(),
            argv: Some(vec!["/bin/true".to_string()]),
            schedule: "0 3 * * *".to_string(),
            timezone: "UTC".to_string(),
            on_overlap: "skip".to_string(),
            catch_up: "none".to_string(),
            success_codes: Some(vec![0]),
            ..Default::default()
        };
        st.put_definition(job, 0, "test").unwrap();
        sup.reconcile(st.definitions().unwrap()).await.unwrap();

        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert_eq!(run_count(&st, "held"), before_held);
        assert_eq!(run_count(&st, "oneshot"), before_oneshot);
        assert_eq!(run_count(&st, "crasher"), before_crasher);
        assert!(sup.state("held").held && !sup.state("held").active);
        assert_eq!(sup.state("crasher").status, "exhausted");

        // Editing oneshot starts its new revision while leaving held alone.
        let (mut stored, _) = st.definition("oneshot").unwrap();
        stored.argv = Some(vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            "exit 0".to_string(),
        ]);
        let rev = stored.revision;
        st.put_definition(stored, rev, "test").unwrap();
        sup.reconcile(st.definitions().unwrap()).await.unwrap();

        wait_until(Duration::from_secs(10), "edited worker started", || {
            run_count(&st, "oneshot") == before_oneshot + 1
        })
        .await;
        assert_eq!(run_count(&st, "held"), before_held);

        // Reload is the operator reset: it lifts the hold.
        sup.reload(st.definitions().unwrap()).await.unwrap();
        wait_until(Duration::from_secs(10), "reload lifted hold", || {
            sup.state("held").active
        })
        .await;

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_reconcile_preserves_manually_started_non_autostart_worker() {
        let (_dir, st, ex, sup) = setup();
        let mut manual = worker_def("manual-svc", &["/bin/sleep", "30"], 0, 5);
        manual.autostart = Some(false);
        let manual = st.put_definition(manual, 0, "test").unwrap();

        sup.reload(st.definitions().unwrap()).await.unwrap();
        assert!(!sup.state("manual-svc").active);

        sup.start_definition(manual).await.unwrap();
        wait_until(Duration::from_secs(5), "manual started", || {
            sup.state("manual-svc").active
        })
        .await;
        let run_id_before = sup.mu.lock().active.get("manual-svc").cloned().unwrap();

        // Unrelated reconcile must keep manual-svc running without restarting it.
        sup.reconcile(st.definitions().unwrap()).await.unwrap();
        assert!(sup.state("manual-svc").active);
        assert_eq!(
            sup.mu.lock().active.get("manual-svc").cloned().unwrap(),
            run_id_before
        );

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_stops_workers_as_shutdown_stops() {
        for how in ["shutdown", "reload"] {
            let (_dir, st, _ex, _) = setup();
            let fake = RunningExecutor::new();
            let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
            let d = worker_def("svc", &["/bin/sleep", "30"], 30, 5);

            sup.reload(vec![d]).await.unwrap();
            let mut started_rx = fake.started_tx.subscribe();
            started_rx.wait_for(|&s| s).await.unwrap();

            let want = if how == "shutdown" {
                sup.begin_shutdown();
                "shutdown"
            } else {
                sup.reload(Vec::new()).await.unwrap();
                "stop"
            };

            let mut done_rx = fake.done_tx.subscribe();
            tokio::time::timeout(Duration::from_secs(5), done_rx.wait_for(|&d| d))
                .await
                .expect("worker run was not stopped")
                .unwrap();

            let stops = fake.stops.lock().clone();
            assert!(!stops.is_empty() && stops[0] == want, "how={how} stops={stops:?}");

            sup.shutdown(Duration::from_secs(5)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_restart_cancelled_by_stop_during_grace() {
        let (_dir, st, _ex, _) = setup();
        let (fake, mut started_rx, mut stopped_rx, release) = GraceExecutor::new();
        let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
        let d = worker_def("grace-stop", &["/bin/sleep", "60"], 30, 3);

        sup.reload(vec![d.clone()]).await.unwrap();
        started_rx.recv().await.unwrap();

        sup.restart(d.clone()).await.unwrap();
        stopped_rx.recv().await.unwrap();

        // Operator stops worker while Restart is waiting for grace exit.
        sup.stop(&d.name).await.unwrap();
        release.cancel();

        wait_until(Duration::from_secs(2), "held and inactive", || {
            let s = sup.state(&d.name);
            !s.active && s.held
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        sup.shutdown(Duration::from_secs(5)).await.unwrap();

        assert_eq!(
            fake.start_count(),
            1,
            "Stop during Restart grace must keep worker stopped"
        );
    }

    #[tokio::test]
    async fn test_restart_cancelled_by_reconcile_disable_or_remove_during_grace() {
        for mode in ["disabled", "removed"] {
            let (_dir, st, _ex, _) = setup();
            let (fake, mut started_rx, mut stopped_rx, release) = GraceExecutor::new();
            let sup = Supervisor::new_inner(Arc::clone(&st), fake.clone(), None);
            let d = worker_def("grace-reconcile", &["/bin/sleep", "60"], 30, 3);

            sup.reload(vec![d.clone()]).await.unwrap();
            started_rx.recv().await.unwrap();

            sup.restart(d.clone()).await.unwrap();
            stopped_rx.recv().await.unwrap();

            let next_defs = if mode == "disabled" {
                let mut disabled_d = d.clone();
                disabled_d.enabled = Some(false);
                vec![disabled_d]
            } else {
                Vec::new()
            };

            let sup_rec = Arc::clone(&sup);
            let rec_handle = tokio::spawn(async move { sup_rec.reconcile(next_defs).await });

            wait_until(Duration::from_secs(2), "reconcile cleared restart_defs", || {
                !sup.mu.lock().restart_defs.contains_key(&d.name)
            })
            .await;

            release.cancel();
            rec_handle.await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            sup.shutdown(Duration::from_secs(5)).await.unwrap();

            assert_eq!(
                fake.start_count(),
                1,
                "Reconcile ({mode}) during Restart grace must not revive worker"
            );
        }
    }

    #[tokio::test]
    async fn test_accepted_restart_does_not_require_second_clear() {
        let (_dir, st, _ex, _) = setup();
        let (fake, mut started_rx, release) = GatedExecutor::new();
        let sup = Supervisor::new_inner(Arc::clone(&st), fake, None);
        let d = worker_def("restart", &["/bin/true"], 30, 3);

        sup.reload(vec![d.clone()]).await.unwrap();
        started_rx.recv().await.unwrap();

        sup.restart(d).await.unwrap();
        st.close().unwrap();
        release.cancel();

        tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .expect("accepted restart attempted a second metadata clear")
            .unwrap();

        sup.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_prevents_manual_starts_and_joins_restart() {
        let (_dir, st, ex, sup) = setup();
        let d = worker_def("shutdown-restart", &["/bin/sleep", "30"], 0, 3);
        st.put_definition(d.clone(), 0, "test").unwrap();
        let defs = st.definitions().unwrap();

        sup.reload(defs.clone()).await.unwrap();
        sup.restart(defs[0].clone()).await.unwrap();
        sup.begin_shutdown();
        sup.shutdown(Duration::from_secs(5)).await.unwrap();

        let before = run_count(&st, &d.name);
        assert!(matches!(
            sup.start_definition(defs[0].clone()).await,
            Err(ExecutorError::Shutdown)
        ));
        assert!(matches!(
            sup.restart(defs[0].clone()).await,
            Err(ExecutorError::Shutdown)
        ));
        assert!(matches!(
            sup.reload(defs).await,
            Err(ExecutorError::Shutdown)
        ));
        assert_eq!(run_count(&st, &d.name), before);
        assert!(!sup.state(&d.name).active);

        ex.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn test_reload_and_explicit_start_reset_budget() {
        for change in ["reload", "revision", "hash"] {
            let (_dir, st, _ex, _) = setup();
            let (fake, mut started_rx) = BlockingExecutor::new();
            let sup = Supervisor::new_inner(Arc::clone(&st), fake, None);
            let mut d = worker_def("reset", &["/bin/true"], 30, 5);

            sup.reload(vec![d.clone()]).await.unwrap();
            started_rx.recv().await.unwrap();

            sup.mu.lock().failures.insert(d.name.clone(), 4);
            match change {
                "revision" => d.revision += 1,
                "hash" => d.argv = Some(vec!["/bin/false".to_string()]),
                _ => {}
            }
            sup.reload(vec![d.clone()]).await.unwrap();
            if change != "reload" {
                started_rx.recv().await.unwrap();
            }
            assert_eq!(sup.state(&d.name).failures, 0, "change={change}");
            sup.shutdown(Duration::from_secs(5)).await.unwrap();
        }

        // Explicit start resets budget even before first reload.
        let (_dir, _st, _ex, sup) = setup();
        let d = worker_def("reset", &["/bin/true"], 30, 5);
        sup.mu.lock().failures.insert(d.name.clone(), 5);
        sup.start_definition(d.clone()).await.unwrap();
        assert_eq!(sup.state(&d.name).failures, 0);
    }

    #[tokio::test]
    async fn test_worker_restarts_without_waiting_for_finalization() {
        let (dir, st, ex, sup) = setup();
        let mut def = worker_def("finalize-later", &["/bin/sleep", "0.3"], 3600, 100);
        def.restart_delay = 0;
        let def = st.put_definition(def, 0, "test").unwrap();

        let saboteur = rusqlite::Connection::open(dir.path().join("minicrond.db")).unwrap();
        saboteur
            .execute_batch(
                "CREATE TRIGGER reject_terminal BEFORE UPDATE ON runs \
                 WHEN NEW.status='succeeded' \
                 BEGIN SELECT RAISE(ABORT, 'injected terminal write failure'); END;",
            )
            .unwrap();

        sup.reload(st.definitions().unwrap()).await.unwrap();

        let mut first_id = String::new();
        wait_until(Duration::from_secs(10), "first run finalizing", || {
            let runs = st.runs(&def.name, 10).unwrap();
            if let Some(last) = runs.last() {
                if ex.finalizing(&last.id) {
                    first_id = last.id.clone();
                    return true;
                }
            }
            false
        })
        .await;

        // Next lifetime starts from in-memory outcome without waiting for DB.
        wait_until(
            Duration::from_secs(10),
            "second lifetime started while first still finalizing",
            || {
                sup.mu
                    .lock()
                    .active
                    .get(&def.name)
                    .is_some_and(|cur| !cur.is_empty() && cur != &first_id)
            },
        )
        .await;

        saboteur
            .execute_batch("DROP TRIGGER reject_terminal;")
            .unwrap();

        wait_until(Duration::from_secs(15), "first run finalized after recovery", || {
            st.run(&first_id)
                .map(|r| r.status == "succeeded")
                .unwrap_or(false)
        })
        .await;

        sup.begin_shutdown();
        let _ = ex.shutdown(Duration::from_secs(5)).await;
        let _ = sup.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test]
    async fn test_shutdown_does_not_wait_for_reload_of_long_grace_worker() {
        let (_dir, st, ex, sup) = setup();
        let mut v1 = worker_def(
            "stubborn",
            &["/bin/sh", "-c", "trap '' TERM; sleep 30"],
            0,
            100,
        );
        v1.grace = 30;
        let v1 = st.put_definition(v1, 0, "test").unwrap();

        sup.reload(st.definitions().unwrap()).await.unwrap();
        wait_until(Duration::from_secs(10), "stubborn active", || {
            sup.state("stubborn").active
        })
        .await;

        let mut v2 = v1.clone();
        v2.restart_delay = 2; // different canonical definition forces replacement
        let reloaded = Arc::new(AtomicBool::new(false));
        let reloaded_c = Arc::clone(&reloaded);
        let sup_c = Arc::clone(&sup);
        let reload_handle = tokio::spawn(async move {
            let _ = sup_c.reload(vec![v2]).await;
            reloaded_c.store(true, Ordering::SeqCst);
        });

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!reloaded.load(Ordering::SeqCst));

        let began = tokio::time::Instant::now();
        let err = sup.shutdown(Duration::from_millis(500)).await;
        assert!(
            began.elapsed() < Duration::from_secs(3),
            "shutdown blocked behind long-grace reload: {:?}",
            began.elapsed()
        );
        assert!(
            err.is_err(),
            "shutdown reported success while old worker was still in grace period"
        );

        let _ = ex.shutdown(Duration::from_millis(500)).await;
        tokio::time::timeout(Duration::from_secs(10), reload_handle)
            .await
            .expect("reload never returned after shutdown")
            .unwrap();

        sup.shutdown(Duration::from_secs(10))
            .await
            .expect("final join failed");
        assert_eq!(
            run_count(&st, "stubborn"),
            1,
            "a replacement must not start during shutdown"
        );
    }

    #[tokio::test]
    async fn test_read_states_returns_db_error_and_does_not_hide_it() {
        let (_dir, st, _ex, sup) = setup();
        st.close().unwrap();
        assert!(
            sup.read_states(&["svc".to_string()]).await.is_err(),
            "read_states must return database errors rather than rendering stopped"
        );
    }

    #[tokio::test]
    async fn test_persist_exhaustion_handles_revision_conflict_as_stale() {
        let (_dir, st, _ex, sup) = setup();
        let d = worker_def("stale-rev", &["/bin/false"], 30, 1);
        let mut stored = st.put_definition(d, 0, "test").unwrap();
        let stale_def = stored.clone();
        // Bump revision in the DB so stale_def's revision no longer matches.
        stored.restart_delay = 5;
        let rev = stored.revision;
        st.put_definition(stored, rev, "test").unwrap();

        let cancel = CancellationToken::new();
        assert!(
            sup.persist_exhaustion(
                &cancel,
                &Arc::new(stale_def.clone()),
                0,
                1,
                "r-1",
                "exit_nonzero"
            )
            .await
        );
        // Stale revision conflict clears in-memory exhaustion & pending cleanly.
        assert!(sup.state(&stale_def.name).exhaustion.is_none());
        assert!(!sup.state(&stale_def.name).exhaustion_pending);
        assert!(st.worker_exhaustions().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_on_exhausted_panic_is_isolated() {
        let (_dir, st, _ex, _) = setup();
        let mut d = worker_def("panic-cb", &["/bin/false"], 30, 1);
        d.restart_delay = 0;
        let d = Arc::new(st.put_definition(d, 0, "test").unwrap());

        let fake = InstantExecutor::new(Arc::clone(&st), "failed", 0, None);
        let cb: OnExhaustedCallback = Arc::new(|_def, _outcome| {
            panic!("callback panic must be caught by fault::call");
        });
        let sup = Supervisor::new_inner(Arc::clone(&st), fake, Some(cb));
        let cancel = CancellationToken::new();
        sup.loop_body(&cancel, &d).await;

        assert_eq!(sup.state(&d.name).status, "exhausted");
        assert!(!sup.state(&d.name).exhaustion_pending);
        assert!(st.worker_exhaustions().unwrap().contains_key(&d.name));
    }
}
