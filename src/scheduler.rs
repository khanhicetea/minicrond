//! Job scheduler.
//!
//! Ported from Go's `internal/scheduler/` (`scheduler.go` and `definition.go`).
//!
//! Architecture invariants:
//! - Zero per-job OS threads: each active scheduled job runs as a lightweight
//!   Tokio task sleeping on `tokio::time::sleep` (capped at 30 s for wall-clock
//!   jump checks).
//! - Execution first (ADR-16): schedule position survives failed passes in
//!   memory; failed schedule-state reads/writes never prevent a job from firing,
//!   and state writes are skipped immediately while `exec.storage_degraded()` is
//!   true.
//! - Relaxed schedule state floor (ADR-18): on startup/reload with matching
//!   schedule hash, `store.last_scheduled_fire` provides a floor for `last_fire`
//!   in case relaxed `schedule_state` trailed durable run rows after power loss.
//! - Selective reload: unchanged live loops are kept untouched; changed,
//!   removed, disabled, or exited loops are canceled and synchronously joined
//!   before replacements start.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cron::CompiledSchedule;
use crate::executor;
use crate::model::{self, Definition};
use crate::profile::Profile;
use crate::store::{Store, StoreError};
use crate::{log_error, log_info, log_warn};

/// Bounds one schedule-state write; a stalled database must not delay the next
/// fire.
const STATE_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum monotonic sleep before re-checking wall-clock time.
const MAX_WALL_WAIT: Duration = Duration::from_secs(30);

/// Outer pass retry backoff bounds.
const MIN_PASS_BACKOFF: Duration = Duration::from_secs(1);
const MAX_PASS_BACKOFF: Duration = Duration::from_secs(60);

/// Catch-up bounds. They only limit CPU spent counting missed occurrences;
/// the latest missed occurrence is always computed exactly.
const MAX_CATCH_UP_COUNT: i64 = 100_000;
const MAX_CATCH_UP_WINDOW: usize = 100_000;

/// Message returned when a schedule-state write is skipped because run-history
/// storage is known to be failing (ADR-16).
const ERR_STATE_SKIPPED: &str = "metadata storage is degraded; schedule state is kept in memory";

/// Errors returned by [`Scheduler`] operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchedulerError {
    /// Returned by [`Scheduler::reload`] after [`Scheduler::stop`].
    #[error("scheduler stopped")]
    Stopped,
}

/// Manages scheduled job firing loops.
pub struct Scheduler {
    store: Arc<Store>,
    exec: Arc<executor::Service>,
    profile: Profile,
    state: Mutex<SchedulerState>,
    #[cfg(test)]
    loop_hook: parking_lot::Mutex<Option<Arc<dyn Fn(&str) + Send + Sync>>>,
}

struct SchedulerState {
    running: HashMap<String, ScheduledLoop>,
    stopped: bool,
    #[cfg(test)]
    next_id: u64,
}

struct ScheduledLoop {
    def: Arc<Definition>,
    cancel: CancellationToken,
    handle: JoinHandle<()>,
    #[cfg(test)]
    id: u64,
}

impl Scheduler {
    /// Creates a new scheduler backed by `store` and `exec` using [`Profile::Default`].
    pub fn new(store: Arc<Store>, exec: Arc<executor::Service>) -> Arc<Self> {
        Self::new_with_profile(store, exec, Profile::Default)
    }

    /// Creates a new scheduler configured for `profile`.
    pub fn new_with_profile(
        store: Arc<Store>,
        exec: Arc<executor::Service>,
        profile: Profile,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            exec,
            profile,
            state: Mutex::new(SchedulerState {
                running: HashMap::new(),
                stopped: false,
                #[cfg(test)]
                next_id: 0,
            }),
            #[cfg(test)]
            loop_hook: parking_lot::Mutex::new(None),
        })
    }

    /// Reconciles active scheduling loops against `defs`.
    ///
    /// - Schedules definitions with `kind == "job"`, `is_enabled() == true`, and
    ///   non-empty `schedule`.
    /// - Keeps unchanged live loops untouched.
    /// - Cancels and synchronously joins changed, removed, disabled, or exited
    ///   loops before starting replacements.
    /// - Returns [`SchedulerError::Stopped`] if [`Scheduler::stop`] was called.
    pub async fn reload(&self, defs: Vec<Definition>) -> Result<(), SchedulerError> {
        let mut state = self.state.lock().await;
        if state.stopped {
            return Err(SchedulerError::Stopped);
        }

        // Move enabled scheduled definitions into a lookup map so new/replaced
        // loops share `Arc<Definition>` with zero `Definition::clone` calls.
        let mut wanted: HashMap<String, Definition> = HashMap::with_capacity(defs.len());
        for d in defs {
            if d.kind == model::KIND_JOB && d.is_enabled() && !d.schedule.is_empty() {
                wanted.insert(d.name.clone(), d);
            }
        }

        // Join changed, removed, disabled, or exited loops before replacements
        // start, preserving the one-loop-per-job rule near a scheduled fire.
        let running_names: Vec<String> = state.running.keys().cloned().collect();
        for name in running_names {
            let keep = match (state.running.get(&name), wanted.get(&name)) {
                (Some(old), Some(want)) => {
                    same_definition(&old.def, want) && !old.handle.is_finished()
                }
                _ => false,
            };
            if keep {
                continue;
            }
            if let Some(old) = state.running.remove(&name) {
                old.cancel.cancel();
                join_loop(old.handle, &name).await;
            }
        }

        for (name, d) in wanted {
            if state.running.contains_key(&name) {
                continue;
            }
            let d = Arc::new(d);
            let cancel = CancellationToken::new();
            let run_cancel = cancel.clone();
            let store = Arc::clone(&self.store);
            let exec = Arc::clone(&self.exec);
            let loop_def = Arc::clone(&d);
            let use_timerfd = self.profile.use_realtime_timerfd();
            #[cfg(test)]
            let hook = self.loop_hook.lock().clone();

            let handle = tokio::spawn(async move {
                let job_name = loop_def.name.clone();
                let inner_cancel = run_cancel.clone();
                let res = CatchUnwindFuture(AssertUnwindSafe(run_loop(
                    store,
                    exec,
                    inner_cancel,
                    loop_def,
                    use_timerfd,
                    #[cfg(test)]
                    hook,
                )))
                .await;
                run_cancel.cancel();
                if let Err((msg, stack)) = res {
                    log_error!(
                        "scheduler loop panicked",
                        "job" => &job_name,
                        "error" => &msg,
                        "stack" => &stack
                    );
                }
            });

            #[cfg(test)]
            let id = {
                state.next_id += 1;
                state.next_id
            };

            state.running.insert(
                name,
                ScheduledLoop {
                    def: d,
                    cancel,
                    handle,
                    #[cfg(test)]
                    id,
                },
            );
        }

        Ok(())
    }

    /// Cancels all scheduling loops and waits until they can no longer fire.
    pub async fn stop(&self) {
        let mut state = self.state.lock().await;
        state.stopped = true;
        let loops: Vec<(String, ScheduledLoop)> = state.running.drain().collect();
        for (_, lp) in &loops {
            lp.cancel.cancel();
        }
        for (name, lp) in loops {
            join_loop(lp.handle, &name).await;
        }
    }

    /// Computes the next scheduled fire instant after `now` for an enabled
    /// scheduled job definition (using `now` as anchor for `@every` schedules).
    ///
    /// Returns `None` for non-job, disabled, unscheduled, invalid, or
    /// non-firing definitions.
    pub fn next_fire_for(def: &Definition, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if def.kind != model::KIND_JOB || !def.is_enabled() || def.schedule.is_empty() {
            return None;
        }
        let compiled = CompiledSchedule::compile(&def.schedule, &def.timezone).ok()?;
        compiled.next_fire(now, now)
    }
}

async fn join_loop(handle: JoinHandle<()>, job: &str) {
    if let Err(err) = handle.await {
        if err.is_panic() {
            log_error!("scheduler loop panicked", "job" => job, "error" => err);
        }
    }
}

/// Zero-allocation future wrapper isolating unwinding panics inside async
/// scheduler loops (Tokio equivalent of Go's `fault.Call`).
struct CatchUnwindFuture<F>(AssertUnwindSafe<F>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, (String, String)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is structurally pinned to its inner future `F`.
        // If `F::poll` unwinds, we return `Poll::Ready(Err(_))` immediately so
        // `F` is never polled again.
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

/// Exact field-by-field comparison of two [`Definition`] values, matching Go's
/// `sameDefinition` in `internal/scheduler/definition.go`.
///
/// `Option<Vec<_>>` and `Option<BTreeMap<_, _>>` keep `None` distinct from
/// `Some(empty)`, and optional values are compared by value. Exhaustive
/// destructuring guarantees compile-time coverage if a new field is added.
fn same_definition(a: &Definition, b: &Definition) -> bool {
    let Definition {
        id,
        name,
        kind,
        revision,
        source,
        enabled,
        command,
        argv,
        shell,
        schedule,
        timezone,
        catch_up,
        on_overlap,
        on_history_unavailable,
        retries,
        retry_delay,
        run_on_start,
        run_as,
        working_dir,
        env_base,
        env,
        secret_env,
        env_file,
        timeout,
        grace,
        stop_signal,
        success_codes,
        keep_runs,
        keep_for,
        log_max,
        log_on_full,
        labels,
        alerts,
        autostart,
        restart,
        restart_delay,
        max_restart_attempts,
        restart_backoff_max,
        healthy_after,
        priority,
        next_fire_at,
    } = a;

    *id == b.id
        && *name == b.name
        && *kind == b.kind
        && *revision == b.revision
        && *source == b.source
        && *enabled == b.enabled
        && *command == b.command
        && *argv == b.argv
        && *shell == b.shell
        && *schedule == b.schedule
        && *timezone == b.timezone
        && *catch_up == b.catch_up
        && *on_overlap == b.on_overlap
        && *on_history_unavailable == b.on_history_unavailable
        && *retries == b.retries
        && *retry_delay == b.retry_delay
        && *run_on_start == b.run_on_start
        && *run_as == b.run_as
        && *working_dir == b.working_dir
        && *env_base == b.env_base
        && *env == b.env
        && *secret_env == b.secret_env
        && *env_file == b.env_file
        && *timeout == b.timeout
        && *grace == b.grace
        && *stop_signal == b.stop_signal
        && *success_codes == b.success_codes
        && *keep_runs == b.keep_runs
        && *keep_for == b.keep_for
        && *log_max == b.log_max
        && *log_on_full == b.log_on_full
        && *labels == b.labels
        && *alerts == b.alerts
        && *autostart == b.autostart
        && *restart == b.restart
        && *restart_delay == b.restart_delay
        && *max_restart_attempts == b.max_restart_attempts
        && *restart_backoff_max == b.restart_backoff_max
        && *healthy_after == b.healthy_after
        && *priority == b.priority
        && *next_fire_at == b.next_fire_at
}

/// Computes the schedule identity hash `sha256(schedule + "\0" + timezone)`.
fn schedule_hash(schedule: &str, timezone: &str) -> String {
    let mut buf = Vec::with_capacity(schedule.len() + 1 + timezone.len());
    buf.extend_from_slice(schedule.as_bytes());
    buf.push(0);
    buf.extend_from_slice(timezone.as_bytes());
    model::sha256_hex(&buf)
}

/// In-memory schedule position carried across `run_pass` retries in a single
/// job loop (ADR-16). The database copy is a persistence of it, not a
/// precondition for firing.
struct ScheduleMemory {
    known: bool,
    hash: String,
    anchor: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    /// Marks an episode of failed schedule-state writes, logged once when it
    /// begins and once when it ends.
    persist_failing: bool,
}

impl Default for ScheduleMemory {
    fn default() -> Self {
        Self {
            known: false,
            hash: String::new(),
            anchor: model::zero_utc(),
            last: None,
            persist_failing: false,
        }
    }
}

impl ScheduleMemory {
    fn persist_result(&mut self, job: &str, res: Result<(), String>) {
        match res {
            Err(err) if !self.persist_failing => {
                self.persist_failing = true;
                log_error!(
                    "scheduler: persisting schedule state failed; firing continues from memory",
                    "job" => job,
                    "error" => err
                );
            }
            Ok(()) if self.persist_failing => {
                self.persist_failing = false;
                log_info!(
                    "scheduler: persisting schedule state recovered",
                    "job" => job
                );
            }
            _ => {}
        }
    }
}

/// Sleeps until wall-clock `target` or cancellation.
///
/// Returns `false` if `cancel` fired before reaching `target`, and `true` if
/// `target` elapsed or the system realtime clock stepped (the caller should
/// re-check `Utc::now()`).
///
/// On Linux when `use_timerfd` is `true`, arms a `CLOCK_REALTIME` `timerfd`
/// with `TFD_TIMER_ABSTIME | TFD_TIMER_CANCEL_ON_SET` via Tokio's `AsyncFd`
/// so long sleeps incur zero periodic wakeups while still waking immediately
/// on NTP/VM-resume clock jumps (`ECANCELED`).
pub(crate) async fn sleep_until_wall_time(
    target: DateTime<Utc>,
    cancel: &CancellationToken,
    use_timerfd: bool,
) -> bool {
    if cancel.is_cancelled() {
        return false;
    }
    let now = Utc::now();
    if now >= target {
        return true;
    }

    #[cfg(target_os = "linux")]
    if use_timerfd {
        if let Ok(completed) = sleep_until_wall_time_timerfd(target, cancel).await {
            return completed;
        }
    }

    let wait = (target - now)
        .to_std()
        .unwrap_or(Duration::ZERO)
        .min(MAX_WALL_WAIT);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = tokio::time::sleep(wait) => true,
    }
}

#[cfg(target_os = "linux")]
pub(crate) async fn sleep_until_wall_time_timerfd(
    target: DateTime<Utc>,
    cancel: &CancellationToken,
) -> std::io::Result<bool> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use tokio::io::unix::AsyncFd;
    use tokio::io::Interest;

    let secs = target.timestamp();
    if secs <= 0 {
        return Ok(true);
    }
    let nsecs = target.timestamp_subsec_nanos().min(999_999_999) as libc::c_long;

    // SAFETY: `timerfd_create` with valid clock & flags; returned fd is owned immediately.
    let raw_fd = unsafe {
        libc::timerfd_create(
            libc::CLOCK_REALTIME,
            libc::TFD_NONBLOCK | libc::TFD_CLOEXEC,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw_fd >= 0` is a freshly created file descriptor exclusively owned here.
    let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };

    let spec = libc::itimerspec {
        it_interval: libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        },
        it_value: libc::timespec {
            tv_sec: secs as _,
            tv_nsec: nsecs,
        },
    };
    // SAFETY: valid owned timerfd and properly initialized `itimerspec`.
    let rc = unsafe {
        libc::timerfd_settime(
            owned.as_raw_fd(),
            libc::TFD_TIMER_ABSTIME | libc::TFD_TIMER_CANCEL_ON_SET,
            &spec,
            std::ptr::null_mut(),
        )
    };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }

    // SAFETY: `owned` is an exclusively owned `OwnedFd` that remains valid and
    // open for the full lifetime of the returned `AsyncFd`.
    let async_fd = unsafe { AsyncFd::register_with_interest(owned, Interest::READABLE) }?;
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(false),
            ready = async_fd.readable() => {
                let mut guard = ready?;
                let mut buf = [0u8; 8];
                // SAFETY: reading 8 bytes into stack buffer from valid non-blocking timerfd.
                let n = unsafe {
                    libc::read(
                        guard.get_inner().as_raw_fd(),
                        buf.as_mut_ptr().cast::<libc::c_void>(),
                        buf.len(),
                    )
                };
                if n == 8 {
                    return Ok(true);
                }
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ECANCELED) {
                    // System realtime clock jumped; wake caller immediately.
                    return Ok(true);
                }
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    guard.clear_ready();
                    continue;
                }
                return Err(err);
            }
        }
    }
}

/// Outer scheduling loop: restarts a failed scheduling pass with capped
/// exponential backoff (`1s` .. `60s`), resetting to `1s` after a pass that
/// ran longer than `60s`.
async fn run_loop(
    store: Arc<Store>,
    exec: Arc<executor::Service>,
    cancel: CancellationToken,
    d: Arc<Definition>,
    use_timerfd: bool,
    #[cfg(test)] hook: Option<Arc<dyn Fn(&str) + Send + Sync>>,
) {
    #[cfg(test)]
    if let Some(ref h) = hook {
        h(&d.name);
    }

    let mut backoff = MIN_PASS_BACKOFF;
    let mut state = ScheduleMemory::default();
    loop {
        let started = Instant::now();
        let res = run_pass(&store, &exec, &cancel, &d, use_timerfd, &mut state).await;
        if res.is_ok() || cancel.is_cancelled() {
            return;
        }
        let err = res.unwrap_err();
        if started.elapsed() > MAX_PASS_BACKOFF {
            backoff = MIN_PASS_BACKOFF;
        }
        log_error!(
            "scheduler: scheduling pass failed; retrying",
            "job" => &d.name,
            "retry_in" => format!("{backoff:?}"),
            "error" => &err
        );
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MAX_PASS_BACKOFF);
    }
}

/// Performs one schedule-state write bounded by [`STATE_WRITE_TIMEOUT`] via
/// `Store`'s async `MetaWriter` (eliminating per-fire `spawn_blocking`).
///
/// While the executor knows metadata storage is failing, the write is skipped
/// immediately so SQLite's busy handler cannot delay scheduled fires (ADR-16).
#[allow(clippy::too_many_arguments)]
async fn write_state_cancellable(
    store: &Arc<Store>,
    exec: &Arc<executor::Service>,
    cancel: &CancellationToken,
    def_id: i64,
    hash: String,
    anchor: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    next: Option<DateTime<Utc>>,
) -> Result<(), String> {
    if exec.storage_degraded() {
        return Err(ERR_STATE_SKIPPED.to_string());
    }
    let fut = store.set_schedule_state_async(def_id, hash, anchor, last, next);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err("scheduler loop cancelled".to_string()),
        res = tokio::time::timeout(STATE_WRITE_TIMEOUT, fut) => match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(err.to_string()),
            Err(_) => Err("schedule state write timed out".to_string()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn persist_next_state(
    store: &Arc<Store>,
    exec: &Arc<executor::Service>,
    cancel: &CancellationToken,
    def_id: i64,
    job: &str,
    hash: &str,
    anchor: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    next: Option<DateTime<Utc>>,
    mem: &mut ScheduleMemory,
    persisted_last: &mut Option<DateTime<Utc>>,
    persisted_next: &mut Option<DateTime<Utc>>,
    has_persisted: &mut bool,
) {
    if *has_persisted && *persisted_last == last && *persisted_next == next {
        return;
    }
    let res = write_state_cancellable(
        store,
        exec,
        cancel,
        def_id,
        hash.to_string(),
        anchor,
        last,
        next,
    )
    .await;
    if cancel.is_cancelled() {
        return;
    }
    let ok = res.is_ok();
    mem.persist_result(job, res);
    if ok {
        *persisted_last = last;
        *persisted_next = next;
        *has_persisted = true;
    }
}

/// Schedules `d` until `cancel` triggers or a transient step fails.
///
/// Returns `Ok(())` when the loop should stop for good (cancellation or an
/// unusable schedule) and `Err(msg)` when a retry may succeed.
async fn run_pass(
    store: &Arc<Store>,
    exec: &Arc<executor::Service>,
    cancel: &CancellationToken,
    d: &Arc<Definition>,
    use_timerfd: bool,
    mem: &mut ScheduleMemory,
) -> Result<(), String> {
    if cancel.is_cancelled() {
        return Ok(());
    }

    let (_, def_hash_str) = match model::canonical_definition(d) {
        Ok(pair) => pair,
        Err(err) => {
            log_error!(
                "scheduler: canonicalizing definition failed",
                "job" => &d.name,
                "error" => err
            );
            return Ok(());
        }
    };
    let def_hash: Arc<str> = Arc::from(def_hash_str);
    let schedule = match CompiledSchedule::compile(&d.schedule, &d.timezone) {
        Ok(s) => s,
        Err(err) => {
            log_error!(
                "scheduler: compiling schedule failed",
                "job" => &d.name,
                "error" => err
            );
            return Ok(());
        }
    };

    let hash = schedule_hash(&d.schedule, &d.timezone);
    let now = Utc::now();
    let anchor: DateTime<Utc>;
    let mut last: Option<DateTime<Utc>>;
    let mut persisted_last: Option<DateTime<Utc>> = None;
    let mut persisted_next: Option<DateTime<Utc>> = None;
    let mut has_persisted = false;

    if mem.known && mem.hash == hash {
        anchor = mem.anchor;
        last = mem.last;
    } else {
        let state_res = {
            let st = Arc::clone(store);
            let def_id = d.id;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                res = tokio::task::spawn_blocking(move || st.schedule_state(def_id)) => res,
            }
        };
        if cancel.is_cancelled() {
            return Ok(());
        }

        match state_res {
            Ok(Ok(stored)) if stored.schedule_hash == hash => {
                anchor = stored.anchor;
                last = stored.last_fire;
                persisted_last = stored.last_fire;
                persisted_next = stored.next_fire;
                has_persisted = true;

                // schedule_state is committed relaxed (ADR-18) and can trail the
                // run rows after a power loss; every fire stores a durable row,
                // so the newest one is a floor for the last fire.
                let fired_res = {
                    let st = Arc::clone(store);
                    let def_id = d.id;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Ok(()),
                        res = tokio::task::spawn_blocking(move || st.last_scheduled_fire(def_id)) => res,
                    }
                };
                if cancel.is_cancelled() {
                    return Ok(());
                }
                match fired_res {
                    Ok(Ok(Some(fired))) => {
                        if last.is_none_or(|l| fired > l) {
                            last = Some(fired);
                            has_persisted = false;
                        }
                    }
                    Ok(Ok(None)) => {}
                    Ok(Err(err)) => {
                        log_warn!(
                            "scheduler: reading the last scheduled run failed; using the stored schedule state",
                            "job" => &d.name,
                            "error" => err
                        );
                    }
                    Err(join_err) => {
                        log_warn!(
                            "scheduler: reading the last scheduled run failed; using the stored schedule state",
                            "job" => &d.name,
                            "error" => join_err
                        );
                    }
                }
            }
            Ok(Ok(_)) | Ok(Err(StoreError::NotFound)) => {
                // Missing state or schedule hash changed: reset catch-up.
                anchor = now;
                last = None;
                let res = write_state_cancellable(
                    store,
                    exec,
                    cancel,
                    d.id,
                    hash.clone(),
                    anchor,
                    None,
                    None,
                )
                .await;
                if cancel.is_cancelled() {
                    return Ok(());
                }
                let ok = res.is_ok();
                mem.persist_result(&d.name, res);
                if ok {
                    persisted_last = last;
                    persisted_next = None;
                    has_persisted = true;
                }
            }
            Ok(Err(err)) => {
                // The database cannot be read: start a fresh schedule from now
                // instead of not firing at all (ADR-16). Missed occurrences
                // before this start are not caught up.
                log_error!(
                    "scheduler: reading schedule state failed; scheduling from now in memory",
                    "job" => &d.name,
                    "error" => err
                );
                anchor = now;
                last = None;
            }
            Err(join_err) => {
                log_error!(
                    "scheduler: reading schedule state failed; scheduling from now in memory",
                    "job" => &d.name,
                    "error" => join_err
                );
                anchor = now;
                last = None;
            }
        }

        mem.known = true;
        mem.hash = hash.clone();
        mem.anchor = anchor;
        mem.last = last;
    }

    if cancel.is_cancelled() {
        return Ok(());
    }

    // Occurrences are missed relative to the last fire or, before the first
    // fire ever happened, relative to the persisted anchor: the stored anchor
    // proves the job existed, so an overdue first occurrence is not time before
    // the job existed.
    if last.is_none_or(|l| l < now) {
        let overdue = match overdue_fires(
            &schedule,
            cancel,
            anchor,
            last,
            now,
            d.catch_up != "latest",
        ) {
            Ok(o) => o,
            Err(err) => {
                if cancel.is_cancelled() {
                    return Ok(());
                }
                log_error!(
                    "scheduler: calculating catch-up fire failed",
                    "job" => &d.name,
                    "error" => err
                );
                return Ok(());
            }
        };

        if overdue.count > 0 {
            if !overdue.exact && d.catch_up != "latest" {
                // The missed count is a lower bound: counting stopped at a CPU
                // safety bound. `latest` is still the true latest occurrence.
                log_warn!(
                    "scheduler: missed occurrence count is incomplete; reporting a lower bound",
                    "job" => &d.name,
                    "count_at_least" => overdue.count,
                    "latest" => model::format_rfc3339_nano(&overdue.latest)
                );
            }
            if cancel.is_cancelled() {
                return Ok(());
            }
            let catchup_res = if d.catch_up == "latest" {
                exec.trigger_scheduled(Arc::clone(d), Arc::clone(&def_hash), overdue.latest)
                    .await
            } else {
                exec.record_missed(
                    (**d).clone(),
                    def_hash.to_string(),
                    overdue.count,
                    overdue.latest,
                )
                .await
                .map(|_| ())
            };
            if let Err(err) = catchup_res {
                if cancel.is_cancelled() || matches!(err, executor::ExecutorError::Shutdown) {
                    return Ok(());
                }
                return Err(format!("catch up: {err}"));
            }
            last = Some(overdue.latest);
            mem.last = last;
            let state_res = write_state_cancellable(
                store,
                exec,
                cancel,
                d.id,
                hash.clone(),
                anchor,
                last,
                None,
            )
            .await;
            if cancel.is_cancelled() {
                return Ok(());
            }
            let ok = state_res.is_ok();
            mem.persist_result(&d.name, state_res);
            if ok {
                persisted_last = last;
                persisted_next = None;
                has_persisted = true;
            } else {
                has_persisted = false;
            }
        }
    }

    // Pin cancellation and reusable timer once outside the scheduling loop to
    // avoid per-tick `WaitForCancellationFuture` link/unlink and timer churn.
    let cancelled = cancel.cancelled();
    tokio::pin!(cancelled);
    let sleep = tokio::time::sleep(Duration::ZERO);
    tokio::pin!(sleep);
    let mut pending_next: Option<DateTime<Utc>> = None;

    while !cancel.is_cancelled() {
        let mut next = match pending_next.take() {
            Some(t) => t,
            None => {
                let t = match schedule.next_fire_distinct(max_time(last, Utc::now()), anchor, last)
                {
                    Some(t) => t,
                    None => {
                        log_error!(
                            "scheduler: calculating next fire failed",
                            "job" => &d.name,
                            "schedule" => &d.schedule
                        );
                        return Ok(());
                    }
                };
                // Keep the pending fire in durable state so API clients display
                // the same instant the scheduler is waiting for.
                persist_next_state(
                    store,
                    exec,
                    cancel,
                    d.id,
                    &d.name,
                    &hash,
                    anchor,
                    last,
                    Some(t),
                    mem,
                    &mut persisted_last,
                    &mut persisted_next,
                    &mut has_persisted,
                )
                .await;
                t
            }
        };

        loop {
            let now = Utc::now();
            if now >= next {
                break;
            }
            let raw_wait = (next - now).to_std().unwrap_or(Duration::ZERO);
            #[cfg(target_os = "linux")]
            if use_timerfd && raw_wait > MAX_WALL_WAIT {
                match sleep_until_wall_time_timerfd(next, cancel).await {
                    Ok(true) => {}
                    Ok(false) => return Ok(()),
                    Err(_) => {
                        sleep
                            .as_mut()
                            .reset(tokio::time::Instant::now() + MAX_WALL_WAIT);
                        tokio::select! {
                            biased;
                            _ = &mut cancelled => return Ok(()),
                            _ = &mut sleep => {}
                        }
                    }
                }
            } else {
                let wait = raw_wait.min(MAX_WALL_WAIT);
                sleep.as_mut().reset(tokio::time::Instant::now() + wait);
                tokio::select! {
                    biased;
                    _ = &mut cancelled => return Ok(()),
                    _ = &mut sleep => {}
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = use_timerfd;
                let wait = raw_wait.min(MAX_WALL_WAIT);
                sleep.as_mut().reset(tokio::time::Instant::now() + wait);
                tokio::select! {
                    biased;
                    _ = &mut cancelled => return Ok(()),
                    _ = &mut sleep => {}
                }
            }
            // Recompute from wall time after each bounded monotonic wait only
            // while the pending slot is still ahead; next_fire is strictly
            // after its input, so recomputing once now has reached `next` would
            // defer that occurrence by another interval — forever.
            let now = Utc::now();
            if now >= next {
                break;
            }
            let recomputed = match schedule.next_fire_distinct(max_time(last, now), anchor, last) {
                Some(t) => t,
                None => {
                    log_error!(
                        "scheduler: recalculating next fire failed",
                        "job" => &d.name,
                        "schedule" => &d.schedule
                    );
                    return Ok(());
                }
            };
            next = recomputed;
            persist_next_state(
                store,
                exec,
                cancel,
                d.id,
                &d.name,
                &hash,
                anchor,
                last,
                Some(next),
                mem,
                &mut persisted_last,
                &mut persisted_next,
                &mut has_persisted,
            )
            .await;
        }

        if cancel.is_cancelled() {
            return Ok(());
        }

        let scheduled = next;
        if let Err(err) = exec
            .trigger_scheduled(Arc::clone(d), Arc::clone(&def_hash), scheduled)
            .await
        {
            if cancel.is_cancelled() || matches!(err, executor::ExecutorError::Shutdown) {
                return Ok(());
            }
            // The watermark still precedes this occurrence, so the next pass
            // applies catch_up to it instead of silently dropping it.
            return Err(format!(
                "trigger occurrence {}: {err}",
                model::format_rfc3339_nano(&scheduled)
            ));
        }
        last = Some(next);
        mem.last = last;

        // Publish the following fire immediately after triggering this one and
        // carry it into the next iteration so it is not recomputed or rewritten.
        let following = match schedule.next_fire_distinct(max_time(last, Utc::now()), anchor, last)
        {
            Some(t) => t,
            None => {
                log_error!(
                    "scheduler: calculating following fire failed",
                    "job" => &d.name,
                    "schedule" => &d.schedule
                );
                let res = write_state_cancellable(
                    store,
                    exec,
                    cancel,
                    d.id,
                    hash.clone(),
                    anchor,
                    last,
                    None,
                )
                .await;
                if !cancel.is_cancelled() {
                    mem.persist_result(&d.name, res);
                }
                return Ok(());
            }
        };
        persist_next_state(
            store,
            exec,
            cancel,
            d.id,
            &d.name,
            &hash,
            anchor,
            last,
            Some(following),
            mem,
            &mut persisted_last,
            &mut persisted_next,
            &mut has_persisted,
        )
        .await;
        pending_next = Some(following);
    }

    Ok(())
}

fn max_time(last: Option<DateTime<Utc>>, now: DateTime<Utc>) -> DateTime<Utc> {
    match last {
        Some(l) if l > now => l,
        _ => now,
    }
}

/// Describes occurrences that elapsed while no scheduler ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OverdueFires {
    first: DateTime<Utc>,
    latest: DateTime<Utc>,
    /// Number of occurrences in `[first, latest]`; a lower bound unless `exact`.
    count: i64,
    /// `false` when `count` was not computed or hit [`MAX_CATCH_UP_COUNT`].
    exact: bool,
}

impl Default for OverdueFires {
    fn default() -> Self {
        let zero = model::zero_utc();
        Self {
            first: zero,
            latest: zero,
            count: 0,
            exact: false,
        }
    }
}

fn duration_to_ns_i128(d: chrono::Duration) -> i128 {
    i128::from(d.num_seconds()) * 1_000_000_000 + i128::from(d.subsec_nanos())
}

fn duration_from_ns_i128(ns: i128) -> chrono::Duration {
    let secs = (ns / 1_000_000_000).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
    let rem = (ns % 1_000_000_000) as i64;
    chrono::Duration::seconds(secs) + chrono::Duration::nanoseconds(rem)
}

/// Finds overdue occurrences in `(last, now]` (or `(anchor, now]` when `last`
/// is `None`), matching Go's `compiledSchedule.overdue`.
///
/// Only treats the schedule as overdue when the first occurrence is strictly
/// before `now`. `count` is enumerated only when `want_count` is true
/// (`catch_up != "latest"`).
fn overdue_fires(
    c: &CompiledSchedule,
    cancel: &CancellationToken,
    anchor: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
    want_count: bool,
) -> Result<OverdueFires, String> {
    let base = last.unwrap_or(anchor);
    let first = c
        .next_fire_distinct(base, anchor, last)
        .ok_or_else(|| format!("schedule {:?} has no future occurrence", c.raw()))?;
    if first >= now {
        return Ok(OverdueFires::default());
    }

    if let Some(interval) = c.interval() {
        let interval_ns = duration_to_ns_i128(interval);
        if interval_ns <= 0 {
            return Err(format!("schedule interval must be positive: {:?}", c.raw()));
        }
        let diff_ns = duration_to_ns_i128(now.signed_duration_since(first));
        let steps = diff_ns / interval_ns;
        let offset = duration_from_ns_i128(steps.saturating_mul(interval_ns));
        let latest = first
            .checked_add_signed(offset)
            .ok_or_else(|| format!("schedule interval exceeds supported time range: {:?}", c.raw()))?;
        let count = if steps >= i128::from(i64::MAX) {
            i64::MAX
        } else {
            (steps as i64).saturating_add(1)
        };
        return Ok(OverdueFires {
            first,
            latest,
            count,
            exact: true,
        });
    }

    let latest = latest_fire(c, cancel, first, anchor, last, now)?;
    let mut out = OverdueFires {
        first,
        latest,
        count: 1,
        exact: true,
    };
    if latest == first {
        return Ok(out);
    }
    if !want_count {
        out.count = 2; // first and latest at least; not counted
        out.exact = false;
        return Ok(out);
    }

    out.count = 0;
    let mut cursor = first;
    while cursor <= now {
        if out.count == MAX_CATCH_UP_COUNT {
            out.exact = false;
            return Ok(out);
        }
        if (out.count & 0xfff) == 0 && cancel.is_cancelled() {
            return Err("cancelled".to_string());
        }
        out.count += 1;
        if cursor == latest {
            break;
        }
        cursor = c
            .next_fire_distinct(cursor, anchor, last)
            .ok_or_else(|| format!("schedule {:?} has no future occurrence", c.raw()))?;
    }
    Ok(out)
}

/// Returns the latest occurrence at or before `now`, given `first < now`.
///
/// Searches backward in growing windows (`1h`, `*8` per step, max
/// [`MAX_CATCH_UP_WINDOW`] steps per window) so a long downtime costs time
/// proportional to the schedule's density near `now`.
fn latest_fire(
    c: &CompiledSchedule,
    cancel: &CancellationToken,
    first: DateTime<Utc>,
    anchor: DateTime<Utc>,
    last: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, String> {
    let span = now.signed_duration_since(first);
    let max_window = chrono::Duration::nanoseconds(i64::MAX / 8);
    let mut window = chrono::Duration::hours(1);
    loop {
        let (start, mut best) = if window >= span || window > max_window {
            (first, Some(first))
        } else {
            (now - window, None)
        };
        let mut cursor = start;
        for steps in 0.. {
            if steps >= MAX_CATCH_UP_WINDOW {
                return Err(format!(
                    "schedule {:?}: more than {} occurrences in a {}s window",
                    c.raw(),
                    MAX_CATCH_UP_WINDOW,
                    window.num_seconds()
                ));
            }
            if (steps & 0xfff) == 0xfff && cancel.is_cancelled() {
                return Err("cancelled".to_string());
            }
            let next = c
                .next_fire_distinct(cursor, anchor, last)
                .ok_or_else(|| format!("schedule {:?} has no future occurrence", c.raw()))?;
            if next > now {
                break;
            }
            best = Some(next);
            cursor = next;
        }
        if let Some(b) = best {
            return Ok(b);
        }
        window = window * 8;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use chrono::{TimeZone, Timelike};
    use tempfile::TempDir;

    use crate::executor::QueueOptions;
    use crate::logstore::Store as LogStore;
    use crate::model::{Definition, Run};
    use crate::sqlite;

    struct TestEnv {
        _data_dir: TempDir,
        _log_dir: TempDir,
        db_path: PathBuf,
        store: Arc<Store>,
        exec: Arc<executor::Service>,
        sched: Arc<Scheduler>,
    }

    fn setup_env_with_opts(max_concurrent: usize, queue_opt: QueueOptions) -> TestEnv {
        let data_dir = TempDir::new().unwrap();
        let log_dir = TempDir::new().unwrap();
        let db_path = data_dir.path().join("minicrond.db");
        let store = Store::open(data_dir.path(), sqlite::Options::default()).unwrap();
        let logs = LogStore::new(log_dir.path()).unwrap();
        let exec = executor::Service::new(
            Arc::clone(&store),
            logs,
            max_concurrent,
            0,
            None,
            queue_opt,
        );
        let sched = Scheduler::new(Arc::clone(&store), Arc::clone(&exec));
        TestEnv {
            _data_dir: data_dir,
            _log_dir: log_dir,
            db_path,
            store,
            exec,
            sched,
        }
    }

    fn setup_env() -> TestEnv {
        setup_env_with_opts(4, QueueOptions::default())
    }

    fn job_def(name: &str, catch_up: &str) -> Definition {
        Definition {
            name: name.to_string(),
            kind: model::KIND_JOB.to_string(),
            enabled: Some(true),
            schedule: "@every 30m".to_string(),
            timezone: "UTC".to_string(),
            catch_up: catch_up.to_string(),
            on_overlap: "skip".to_string(),
            command: "true".to_string(),
            shell: "/bin/sh".to_string(),
            success_codes: Some(vec![0]),
            ..Default::default()
        }
    }

    async fn wait_until<F>(timeout: Duration, mut cond: F, what: &str)
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + timeout;
        while !cond() {
            if Instant::now() >= deadline {
                panic!("timed out waiting for: {what}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn utc(y: i32, m: u32, d: u32, h: u32, min: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, m, d, h, min, s).unwrap()
    }

    // -------------------------------------------------------------------------
    // same_definition tests (matching definition_test.go)
    // -------------------------------------------------------------------------

    #[test]
    fn same_definition_detects_every_field_and_none_vs_empty() {
        let zero = Definition::default();
        assert!(same_definition(&zero, &zero));

        let mutations: Vec<(&str, Box<dyn Fn(&mut Definition)>)> = vec![
            ("id", Box::new(|d| d.id = 1)),
            ("name", Box::new(|d| d.name = "x".into())),
            ("kind", Box::new(|d| d.kind = "job".into())),
            ("revision", Box::new(|d| d.revision = 1)),
            ("source", Box::new(|d| d.source = "config".into())),
            ("enabled", Box::new(|d| d.enabled = Some(false))),
            ("command", Box::new(|d| d.command = "true".into())),
            ("argv_none_vs_empty", Box::new(|d| d.argv = Some(vec![]))),
            ("shell", Box::new(|d| d.shell = "/bin/sh".into())),
            ("schedule", Box::new(|d| d.schedule = "@hourly".into())),
            ("timezone", Box::new(|d| d.timezone = "UTC".into())),
            ("catch_up", Box::new(|d| d.catch_up = "latest".into())),
            ("on_overlap", Box::new(|d| d.on_overlap = "parallel".into())),
            (
                "on_history_unavailable",
                Box::new(|d| d.on_history_unavailable = "skip".into()),
            ),
            ("retries", Box::new(|d| d.retries = 1)),
            ("retry_delay", Box::new(|d| d.retry_delay = 5)),
            ("run_on_start", Box::new(|d| d.run_on_start = true)),
            ("run_as", Box::new(|d| d.run_as = "nobody".into())),
            ("working_dir", Box::new(|d| d.working_dir = "/tmp".into())),
            ("env_base", Box::new(|d| d.env_base = "clean".into())),
            (
                "env_none_vs_empty",
                Box::new(|d| d.env = Some(BTreeMap::new())),
            ),
            (
                "secret_env_none_vs_empty",
                Box::new(|d| d.secret_env = Some(BTreeMap::new())),
            ),
            ("env_file", Box::new(|d| d.env_file = "/etc/env".into())),
            ("timeout", Box::new(|d| d.timeout = 10)),
            ("grace", Box::new(|d| d.grace = 5)),
            ("stop_signal", Box::new(|d| d.stop_signal = "SIGINT".into())),
            (
                "success_codes_none_vs_empty",
                Box::new(|d| d.success_codes = Some(vec![])),
            ),
            ("keep_runs", Box::new(|d| d.keep_runs = 10)),
            ("keep_for", Box::new(|d| d.keep_for = 7)),
            ("log_max", Box::new(|d| d.log_max = 10)),
            ("log_on_full", Box::new(|d| d.log_on_full = "stop".into())),
            (
                "labels_none_vs_empty",
                Box::new(|d| d.labels = Some(BTreeMap::new())),
            ),
            (
                "alerts_none_vs_empty",
                Box::new(|d| d.alerts = Some(vec![])),
            ),
            ("autostart", Box::new(|d| d.autostart = Some(false))),
            ("restart", Box::new(|d| d.restart = "always".into())),
            ("restart_delay", Box::new(|d| d.restart_delay = 5)),
            (
                "max_restart_attempts",
                Box::new(|d| d.max_restart_attempts = 3),
            ),
            (
                "restart_backoff_max",
                Box::new(|d| d.restart_backoff_max = 60),
            ),
            ("healthy_after", Box::new(|d| d.healthy_after = 30)),
            ("priority", Box::new(|d| d.priority = 1)),
            (
                "next_fire_at",
                Box::new(|d| d.next_fire_at = Some(utc(2026, 9, 30, 0, 0, 0))),
            ),
        ];

        for (label, mutate) in mutations {
            let mut changed = zero.clone();
            mutate(&mut changed);
            assert!(
                !same_definition(&zero, &changed) && !same_definition(&changed, &zero),
                "changed field {label} was ignored"
            );
        }

        // Collection and optional value comparisons.
        let make = || {
            let mut env = BTreeMap::new();
            env.insert("key".into(), "value".into());
            let mut secret = BTreeMap::new();
            secret.insert("key".into(), "env:SECRET".into());
            let mut labels = BTreeMap::new();
            labels.insert("key".into(), "value".into());
            Definition {
                enabled: Some(true),
                autostart: Some(false),
                next_fire_at: Some(utc(2026, 9, 30, 0, 0, 0)),
                argv: Some(vec!["echo".into(), "hello".into()]),
                success_codes: Some(vec![0, 2]),
                alerts: Some(vec!["ops".into()]),
                env: Some(env),
                secret_env: Some(secret),
                labels: Some(labels),
                ..Default::default()
            }
        };
        let a = make();
        let b = make();
        assert!(same_definition(&a, &b));

        let mut c = make();
        c.argv.as_mut().unwrap()[1] = "world".into();
        assert!(!same_definition(&a, &c));

        let mut c = make();
        c.env.as_mut().unwrap().insert("key".into(), "other".into());
        assert!(!same_definition(&a, &c));
    }

    // -------------------------------------------------------------------------
    // next_fire_for tests
    // -------------------------------------------------------------------------

    #[test]
    fn next_fire_for_handles_valid_and_invalid_defs() {
        let now = utc(2026, 6, 1, 12, 0, 0);

        let mut d = job_def("j", "none");
        d.schedule = "@every 5m".into();
        assert_eq!(
            Scheduler::next_fire_for(&d, now),
            Some(utc(2026, 6, 1, 12, 5, 0))
        );

        // Disabled job -> None.
        d.enabled = Some(false);
        assert_eq!(Scheduler::next_fire_for(&d, now), None);

        // Worker -> None.
        d.enabled = Some(true);
        d.kind = model::KIND_WORKER.into();
        assert_eq!(Scheduler::next_fire_for(&d, now), None);

        // Empty schedule -> None.
        d.kind = model::KIND_JOB.into();
        d.schedule.clear();
        assert_eq!(Scheduler::next_fire_for(&d, now), None);

        // Invalid schedules -> None.
        for bad in ["@every 0s", "@every -1s", "@every invalid", "0 0 31 2 *"] {
            d.schedule = bad.into();
            assert_eq!(
                Scheduler::next_fire_for(&d, now),
                None,
                "expected None for {bad}"
            );
        }
    }

    // -------------------------------------------------------------------------
    // overdue_fires & latest_fire tests (matching fold_catchup_test.go)
    // -------------------------------------------------------------------------

    #[test]
    fn overdue_first_occurrence_without_last_fire() {
        let cancel = CancellationToken::new();
        let now = utc(2026, 6, 1, 12, 30, 0);
        let anchor = now - chrono::Duration::hours(3);

        let c = CompiledSchedule::compile("@every 1h", "UTC").unwrap();
        let got = overdue_fires(&c, &cancel, anchor, None, now, true).unwrap();
        assert_eq!(got.count, 3);
        assert!(got.exact);
        assert_eq!(got.first, anchor + chrono::Duration::hours(1));
        assert_eq!(got.latest, anchor + chrono::Duration::hours(3));

        // Cron: anchor 12:27:30, now 12:30:00 -> fires 12:28, 12:29, 12:30.
        let c = CompiledSchedule::compile("* * * * *", "UTC").unwrap();
        let got = overdue_fires(
            &c,
            &cancel,
            now - chrono::Duration::seconds(150),
            None,
            now,
            true,
        )
        .unwrap();
        assert_eq!(got.count, 3);
        assert!(got.exact);
        assert_eq!(got.latest, now);

        // Fresh anchor has nothing overdue.
        let got = overdue_fires(
            &c,
            &cancel,
            now,
            None,
            now + chrono::Duration::seconds(30),
            true,
        )
        .unwrap();
        assert_eq!(got.count, 0);
    }

    #[test]
    fn overdue_across_dst_fold_counts_each_wall_minute_once() {
        let cancel = CancellationToken::new();
        let c = CompiledSchedule::compile("* * * * *", "America/New_York").unwrap();
        // last fire 01:59 EDT (05:59Z), now 02:30 EST (07:30Z):
        // fires 02:00..02:30 EST = 31 (second 01:00..01:59 EST suppressed).
        let last = utc(2026, 11, 1, 5, 59, 0);
        let now = utc(2026, 11, 1, 7, 30, 0);
        let got = overdue_fires(
            &c,
            &cancel,
            last - chrono::Duration::hours(1),
            Some(last),
            now,
            true,
        )
        .unwrap();
        assert_eq!(got.count, 31);
        assert!(got.exact);
        assert_eq!(got.first, utc(2026, 11, 1, 7, 0, 0));
        assert_eq!(got.latest, now);
    }

    #[test]
    fn overdue_beyond_ten_thousand_cron_ticks_and_lower_bound() {
        let cancel = CancellationToken::new();
        let now = utc(2026, 6, 1, 12, 30, 20);
        let want_latest = utc(2026, 6, 1, 12, 30, 0);
        let last = want_latest - chrono::Duration::minutes(10_020);
        let c = CompiledSchedule::compile("* * * * *", "UTC").unwrap();

        let got = overdue_fires(
            &c,
            &cancel,
            last - chrono::Duration::hours(1),
            Some(last),
            now,
            true,
        )
        .unwrap();
        assert_eq!(got.count, 10_020);
        assert!(got.exact);
        assert_eq!(got.latest, want_latest);

        let got_latest_only = overdue_fires(
            &c,
            &cancel,
            last - chrono::Duration::hours(1),
            Some(last),
            now,
            false,
        )
        .unwrap();
        assert!(got_latest_only.count > 0);
        assert!(!got_latest_only.exact);
        assert_eq!(got_latest_only.latest, want_latest);

        // ~175k minutes: hits MAX_CATCH_UP_COUNT lower bound while latest stays exact.
        let old_last = now - chrono::Duration::days(122);
        let bounded = overdue_fires(&c, &cancel, old_last, Some(old_last), now, true).unwrap();
        assert!(!bounded.exact);
        assert_eq!(bounded.count, MAX_CATCH_UP_COUNT);
        assert_eq!(bounded.latest, want_latest);
    }

    #[test]
    fn latest_fire_matches_enumeration_across_zones_and_densities() {
        let cancel = CancellationToken::new();
        let zones = ["UTC", "America/New_York", "Australia/Lord_Howe"];
        let exprs = [
            "* * * * *",
            "*/7 * * * *",
            "0 3 * * 1",
            "30 1 * * *",
            "*/15 1 * * *",
            "0 0 1 * *",
            "0 2 * * *",
            "15 4 29 2 *",
            "@hourly",
        ];
        let start = utc(2023, 12, 31, 23, 59, 0);
        for zone in zones {
            for expr in exprs {
                let c = CompiledSchedule::compile(expr, zone).unwrap();
                for span in [
                    chrono::Duration::minutes(30),
                    chrono::Duration::hours(5),
                    chrono::Duration::days(3),
                    chrono::Duration::days(400),
                ] {
                    for offset in [
                        chrono::Duration::zero(),
                        chrono::Duration::days(41),
                        chrono::Duration::days(301) + chrono::Duration::minutes(17),
                    ] {
                        let last = start + offset;
                        let now = last + span;
                        let mut want = None;
                        let mut cur = last;
                        loop {
                            let next = c.next_fire_distinct(cur, last, Some(last)).unwrap();
                            if next > now {
                                break;
                            }
                            want = Some(next);
                            cur = next;
                        }
                        let got =
                            overdue_fires(&c, &cancel, last, Some(last), now, false).unwrap();
                        match want {
                            None => assert_eq!(
                                got.count, 0,
                                "{zone} {expr} last={last} span={span}: expected none"
                            ),
                            Some(w) => assert_eq!(
                                got.latest, w,
                                "{zone} {expr} last={last} span={span}"
                            ),
                        }
                    }
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Live Scheduler tests
    // -------------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_interval_fires_and_preserves_anchor_across_restart() {
        let env = setup_env();
        let mut def = job_def("ticker-job", "none");
        def.schedule = "@every 1s".into();
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let def_id = defs[0].id;

        env.sched.reload(defs.clone()).await.unwrap();
        wait_until(
            Duration::from_secs(6),
            || !env.store.runs("ticker-job", 10).unwrap().is_empty(),
            "@every 1s job to fire",
        )
        .await;

        let state_before = env.store.schedule_state(def_id).unwrap();
        assert!(state_before.last_fire.is_some());
        assert!(state_before.next_fire.is_some());

        // Stop and simulate a restart with a brand new Scheduler instance
        // sharing the same SQLite store: the persisted anchor must be kept!
        env.sched.stop().await;
        let sched2 = Scheduler::new(Arc::clone(&env.store), Arc::clone(&env.exec));
        let before_count = env.store.runs("ticker-job", 50).unwrap().len();
        sched2.reload(defs).await.unwrap();
        wait_until(
            Duration::from_secs(6),
            || env.store.runs("ticker-job", 50).unwrap().len() > before_count,
            "restarted scheduler to fire again",
        )
        .await;

        let state_after = env.store.schedule_state(def_id).unwrap();
        assert_eq!(
            state_after.anchor, state_before.anchor,
            "restart must preserve the persisted @every anchor"
        );
        sched2.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catch_up_none_records_summarized_missed_run() {
        let env = setup_env();
        let def = job_def("missed-job", "none");
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let d = &defs[0];

        // Anchor 195m ago on @every 30m -> 6 missed occurrences (30m..180m).
        let anchor = (Utc::now() - chrono::Duration::minutes(195))
            .with_nanosecond(0)
            .unwrap();
        env.store
            .set_schedule_state(
                d.id,
                &schedule_hash(&d.schedule, &d.timezone),
                anchor,
                Some(anchor),
                None,
            )
            .unwrap();

        env.sched.reload(defs.clone()).await.unwrap();
        wait_until(
            Duration::from_secs(5),
            || {
                env.store
                    .runs("missed-job", 10)
                    .unwrap()
                    .iter()
                    .any(|r| r.status == "missed")
            },
            "summarized missed run",
        )
        .await;

        let runs = env.store.runs("missed-job", 10).unwrap();
        let missed = runs.iter().find(|r| r.status == "missed").unwrap();
        assert_eq!(missed.missed_count, 6);
        assert_eq!(
            missed.scheduled_for,
            Some(anchor + chrono::Duration::minutes(180))
        );

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catch_up_latest_triggers_single_run_including_before_first_fire() {
        let env = setup_env();
        let mut def = job_def("latest-job", "latest");
        def.schedule = "@every 1h".into();
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let d = &defs[0];

        // Persisted anchor 3h10m ago with last = None (restarted before first fire).
        let anchor = (Utc::now() - chrono::Duration::hours(3) - chrono::Duration::minutes(10))
            .with_nanosecond(0)
            .unwrap();
        env.store
            .set_schedule_state(
                d.id,
                &schedule_hash(&d.schedule, &d.timezone),
                anchor,
                None,
                Some(anchor + chrono::Duration::hours(1)),
            )
            .unwrap();

        env.sched.reload(defs.clone()).await.unwrap();
        wait_until(
            Duration::from_secs(5),
            || {
                env.store
                    .runs("latest-job", 10)
                    .unwrap()
                    .iter()
                    .any(|r| r.status == "succeeded")
            },
            "catch-up latest run to succeed",
        )
        .await;

        let runs = env.store.runs("latest-job", 10).unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].trigger, "schedule");
        assert_eq!(
            runs[0].scheduled_for,
            Some(anchor + chrono::Duration::hours(3))
        );

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn schedule_hash_change_resets_anchor_instead_of_catching_up() {
        let env = setup_env();
        let def = job_def("changed-job", "none");
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let d = &defs[0];

        let anchor = (Utc::now() - chrono::Duration::minutes(195))
            .with_nanosecond(0)
            .unwrap();
        let old_hash = schedule_hash("@every 5m", "UTC");
        env.store
            .set_schedule_state(d.id, &old_hash, anchor, Some(anchor), None)
            .unwrap();

        env.sched.reload(defs.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(350)).await;

        let runs = env.store.runs("changed-job", 10).unwrap();
        assert!(
            runs.is_empty(),
            "schedule change produced {} catch-up runs, want 0",
            runs.len()
        );
        let st = env.store.schedule_state(d.id).unwrap();
        assert_eq!(st.schedule_hash, schedule_hash(&d.schedule, &d.timezone));
        assert!(st.anchor > anchor);
        assert_eq!(st.last_fire, None);

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_schedule_state_uses_last_scheduled_fire_floor() {
        // ADR-18: relaxed schedule_state trails durable run rows.
        let env = setup_env();
        let def = job_def("stale-state", "none");
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let d = &defs[0];

        let anchor = (Utc::now() - chrono::Duration::minutes(195))
            .with_nanosecond(0)
            .unwrap();
        env.store
            .set_schedule_state(
                d.id,
                &schedule_hash(&d.schedule, &d.timezone),
                anchor,
                Some(anchor),
                None,
            )
            .unwrap();

        // A durable run row proves anchor+120m already fired.
        let fired = anchor + chrono::Duration::minutes(120);
        let ended = fired + chrono::Duration::seconds(1);
        env.store
            .create_run(&Run {
                id: "fired-before-power-loss".into(),
                definition_id: d.id,
                job: d.name.clone(),
                kind: d.kind.clone(),
                status: "succeeded".into(),
                trigger: "schedule".into(),
                attempt: 1,
                scheduled_for: Some(fired),
                queued_at: fired,
                ended_at: Some(ended),
                ..Default::default()
            })
            .unwrap();

        env.sched.reload(defs.clone()).await.unwrap();
        wait_until(
            Duration::from_secs(5),
            || {
                let runs = env.store.runs(&d.name, 10).unwrap();
                let has_missed = runs.iter().any(|r| r.status == "missed");
                let state = env.store.schedule_state(d.id).unwrap();
                has_missed && state.last_fire == Some(anchor + chrono::Duration::minutes(180))
            },
            "missed run and advanced schedule_state",
        )
        .await;

        let runs = env.store.runs(&d.name, 10).unwrap();
        let missed = runs.iter().find(|r| r.status == "missed").unwrap();
        assert_eq!(missed.missed_count, 2);
        assert_eq!(
            missed.scheduled_for,
            Some(anchor + chrono::Duration::minutes(180))
        );

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn on_overlap_skip_vs_parallel() {
        let env = setup_env();

        let mut skip_def = job_def("overlap-skip", "none");
        skip_def.schedule = "@every 1s".into();
        skip_def.on_overlap = "skip".into();
        skip_def.command = "sleep 2.5".into();
        env.store.put_definition(skip_def, 0, "test").unwrap();

        let mut par_def = job_def("overlap-par", "none");
        par_def.schedule = "@every 1s".into();
        par_def.on_overlap = "parallel".into();
        par_def.command = "sleep 2.5".into();
        env.store.put_definition(par_def, 0, "test").unwrap();

        let defs = env.store.definitions().unwrap();
        env.sched.reload(defs).await.unwrap();

        // Wait until skip job records an overlap_skip AND parallel job launches
        // at least 2 concurrent/non-skipped runs.
        wait_until(
            Duration::from_secs(8),
            || {
                let skip_runs = env.store.runs("overlap-skip", 20).unwrap();
                let par_runs = env.store.runs("overlap-par", 20).unwrap();
                let saw_skip = skip_runs
                    .iter()
                    .any(|r| r.status == "skipped" && r.end_reason == "overlap_skip");
                let par_non_skip = par_runs.iter().filter(|r| r.status != "skipped").count();
                saw_skip && par_non_skip >= 2
            },
            "overlap skip and parallel behaviors",
        )
        .await;

        let par_runs = env.store.runs("overlap-par", 20).unwrap();
        assert!(
            par_runs.iter().all(|r| r.end_reason != "overlap_skip"),
            "parallel job must never record overlap_skip"
        );

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catch_up_latest_queues_when_gate_is_full() {
        let env = setup_env_with_opts(
            1,
            QueueOptions {
                drain_rate: 100,
                ..Default::default()
            },
        );

        let blocker_def = Definition {
            name: "blocker".into(),
            kind: model::KIND_JOB.into(),
            enabled: Some(true),
            command: "sleep 1.2".into(),
            shell: "/bin/sh".into(),
            on_overlap: "parallel".into(),
            success_codes: Some(vec![0]),
            ..Default::default()
        };
        env.store.put_definition(blocker_def, 0, "test").unwrap();
        let (blocker, bh) = env.store.definition("blocker").unwrap();
        env.exec.trigger(blocker, bh, "manual", None).await.unwrap();

        let mut def = job_def("caught-up", "latest");
        def.schedule = "@every 1h".into();
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();
        let caught = defs.iter().find(|d| d.name == "caught-up").unwrap();

        let anchor = (Utc::now() - chrono::Duration::hours(3) - chrono::Duration::minutes(10))
            .with_nanosecond(0)
            .unwrap();
        env.store
            .set_schedule_state(
                caught.id,
                &schedule_hash(&caught.schedule, &caught.timezone),
                anchor,
                None,
                Some(anchor + chrono::Duration::hours(1)),
            )
            .unwrap();

        env.sched.reload(defs.clone()).await.unwrap();
        wait_until(
            Duration::from_secs(5),
            || !env.store.runs("caught-up", 10).unwrap().is_empty(),
            "catch-up run to be queued",
        )
        .await;

        let queued = env.store.runs("caught-up", 10).unwrap()[0].clone();
        assert_eq!(queued.status, "queued");
        assert_eq!(queued.trigger, "schedule");
        assert_eq!(
            queued.scheduled_for,
            Some(anchor + chrono::Duration::hours(3))
        );

        // Reloading must not fire the consumed occurrence a second time.
        env.sched.reload(defs).await.unwrap();
        wait_until(
            Duration::from_secs(10),
            || env.store.run(&queued.id).unwrap().status == "succeeded",
            "queued catch-up run to drain and succeed",
        )
        .await;
        assert_eq!(env.store.runs("caught-up", 10).unwrap().len(), 1);

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reload_keeps_unchanged_restarts_modified_stops_removed_and_ignores_workers() {
        let env = setup_env();
        let mut d = job_def("selective", "none");
        d.schedule = "0 0 1 1 *".into();
        env.store.put_definition(d, 0, "test").unwrap();

        // Also put a worker and an unscheduled job — neither should get a loop.
        let worker_def = Definition {
            name: "bg-worker".into(),
            kind: model::KIND_WORKER.into(),
            enabled: Some(true),
            command: "sleep 60".into(),
            shell: "/bin/sh".into(),
            ..Default::default()
        };
        env.store.put_definition(worker_def, 0, "test").unwrap();
        let mut oneshot = job_def("oneshot", "none");
        oneshot.schedule.clear();
        env.store.put_definition(oneshot, 0, "test").unwrap();

        let defs = env.store.definitions().unwrap();
        let selective = defs.iter().find(|x| x.name == "selective").unwrap().clone();
        env.sched.reload(defs.clone()).await.unwrap();

        let (first_id, first_cancel) = {
            let st = env.sched.state.lock().await;
            assert_eq!(st.running.len(), 1);
            assert!(st.running.contains_key("selective"));
            let lp = &st.running["selective"];
            (lp.id, lp.cancel.clone())
        };

        // Wait for first loop to publish next_fire_at.
        wait_until(
            Duration::from_secs(5),
            || {
                env.store
                    .schedule_next_batch()
                    .unwrap()
                    .contains_key(&selective.id)
            },
            "next_fire_at published",
        )
        .await;

        // Reload with unchanged definitions -> same loop kept.
        env.sched.reload(defs).await.unwrap();
        {
            let st = env.sched.state.lock().await;
            assert_eq!(st.running["selective"].id, first_id);
        }

        // Reload with modified definition -> old loop canceled & joined, new loop started.
        let mut changed = selective.clone();
        changed.command = "printf changed".into();
        changed.revision += 1;
        env.sched.reload(vec![changed.clone()]).await.unwrap();
        assert!(first_cancel.is_cancelled());
        let (second_id, second_cancel) = {
            let st = env.sched.state.lock().await;
            let lp = &st.running["selective"];
            assert_ne!(lp.id, first_id);
            (lp.id, lp.cancel.clone())
        };

        // Reload with disabled definition -> loop stopped and removed.
        let mut disabled = changed;
        disabled.enabled = Some(false);
        env.sched.reload(vec![disabled]).await.unwrap();
        assert!(second_cancel.is_cancelled());
        {
            let st = env.sched.state.lock().await;
            assert!(st.running.is_empty());
            assert!(second_id > first_id);
        }

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reload_after_stop_returns_stopped_and_starts_no_loops() {
        let env = setup_env();
        let mut d = job_def("late", "none");
        d.schedule = "@every 1h".into();
        env.store.put_definition(d, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();

        env.sched.stop().await;
        let err = env.sched.reload(defs).await.unwrap_err();
        assert_eq!(err, SchedulerError::Stopped);
        assert!(env.sched.state.lock().await.running.is_empty());

        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn panic_in_loop_is_caught_closes_loop_and_allows_reload_and_stop() {
        let env = setup_env();
        *env.sched.loop_hook.lock() = Some(Arc::new(|name| {
            if name == "panicky" {
                panic!("simulated scheduler bug");
            }
        }));

        let mut d = job_def("panicky", "none");
        d.schedule = "@every 1h".into();
        env.store.put_definition(d, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();

        env.sched.reload(defs.clone()).await.unwrap();

        // Wait for the panicked task to finish cleanly.
        let first_id = {
            let st = env.sched.state.lock().await;
            st.running["panicky"].id
        };
        wait_until(
            Duration::from_secs(3),
            || {
                env.sched
                    .state
                    .try_lock()
                    .map(|st| st.running["panicky"].handle.is_finished())
                    .unwrap_or(false)
            },
            "panicked loop to finish cleanly",
        )
        .await;

        // Clear the panic hook and reload with the SAME definition:
        // because the previous loop exited, reload must spawn a fresh loop!
        *env.sched.loop_hook.lock() = None;
        env.sched.reload(defs).await.unwrap();
        {
            let st = env.sched.state.lock().await;
            assert_ne!(st.running["panicky"].id, first_id);
        }

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn job_keeps_firing_while_metadata_db_is_unwritable_adr16() {
        let env = setup_env();
        let marks_dir = TempDir::new().unwrap();
        let marks_path = marks_dir.path().join("fired");

        let mut def = job_def("unstoppable", "latest");
        def.shell = "/bin/sh".into();
        def.command = format!("echo x >> {}", marks_path.display());
        def.schedule = "@every 1s".into();
        env.store.put_definition(def, 0, "test").unwrap();
        let defs = env.store.definitions().unwrap();

        let fired_count = || {
            std::fs::read_to_string(&marks_path)
                .map(|s| s.matches('x').count())
                .unwrap_or(0)
        };

        env.sched.reload(defs).await.unwrap();
        wait_until(Duration::from_secs(6), || fired_count() > 0, "initial fire").await;

        // Sabotage both schedule_state writes and runs table via a second SQLite connection.
        let saboteur = rusqlite::Connection::open(&env.db_path).unwrap();
        saboteur
            .execute_batch(
                "CREATE TRIGGER block_state_insert BEFORE INSERT ON schedule_state \
                 BEGIN SELECT RAISE(ABORT, 'injected'); END; \
                 CREATE TRIGGER block_state_update BEFORE UPDATE ON schedule_state \
                 BEGIN SELECT RAISE(ABORT, 'injected'); END; \
                 ALTER TABLE runs RENAME TO runs_offline;",
            )
            .unwrap();

        let during = fired_count();
        wait_until(
            Duration::from_secs(12),
            || fired_count() >= during + 3,
            "job to keep firing while DB is unwritable",
        )
        .await;
        assert!(
            env.exec.storage_degraded(),
            "executor should report degraded storage"
        );

        // Restore DB: deferred runs should be flushed by the executor's finalizer.
        saboteur
            .execute_batch(
                "DROP TRIGGER block_state_insert; \
                 DROP TRIGGER block_state_update; \
                 ALTER TABLE runs_offline RENAME TO runs;",
            )
            .unwrap();

        wait_until(
            Duration::from_secs(12),
            || env.store.runs("unstoppable", 500).unwrap().len() >= during + 3,
            "deferred run history to flush after recovery",
        )
        .await;

        env.sched.stop().await;
        let _ = env.exec.shutdown(Duration::from_secs(5)).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn realtime_timerfd_fires_and_respects_cancellation() {
        let cancel = CancellationToken::new();
        let target = Utc::now() + chrono::Duration::milliseconds(80);
        let started = Instant::now();
        let woke = sleep_until_wall_time_timerfd(target, &cancel)
            .await
            .expect("timerfd sleep");
        assert!(woke);
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "timerfd returned too early: {:?}",
            started.elapsed()
        );

        let far = Utc::now() + chrono::Duration::hours(24);
        let cancel2 = CancellationToken::new();
        let cancel_bg = cancel2.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            cancel_bg.cancel();
        });
        let cancel_start = Instant::now();
        let woke2 = sleep_until_wall_time_timerfd(far, &cancel2)
            .await
            .expect("timerfd cancel");
        assert!(!woke2, "cancelled timerfd must return false");
        assert!(
            cancel_start.elapsed() < Duration::from_secs(2),
            "timerfd cancellation took too long: {:?}",
            cancel_start.elapsed()
        );
    }
}
