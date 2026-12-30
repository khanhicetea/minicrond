//! ADR-11 expensive-read admission gate (`ReadGate`).
//!
//! Expensive reads (JSON log pages, raw log downloads, run metrics, on-demand
//! monitor snapshots) share one bounded admission gate so a burst of diagnostic
//! requests cannot pile up memory or starve job/worker execution. Excess
//! requests wait briefly and are then refused with a retryable 503.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use thiserror::Error;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Default maximum number of concurrent expensive reads.
pub const DEFAULT_READ_SLOTS: usize = 4;

/// Default summed estimated working-set budget across in-flight expensive reads.
pub const DEFAULT_READ_BUDGET_BYTES: i64 = 32 << 20;

/// Default per-request work timeout for expensive reads.
pub const DEFAULT_READ_WORK_TIMEOUT: Duration = Duration::from_secs(20);

/// Largest single-request cost estimate; a smaller configured budget could
/// never admit that request alongside anything else.
pub const MIN_READ_BUDGET_BYTES: i64 = METRICS_COST;

/// Estimated working-set cost for a windowed JSON log page.
pub const LOG_PAGE_COST: i64 = 4 << 20;

/// Estimated working-set cost for a raw log download.
pub const RAW_PAGE_COST: i64 = 4 << 20;

/// Estimated working-set cost for run metrics aggregation.
pub const METRICS_COST: i64 = 8 << 20;

/// Estimated working-set cost for an on-demand `/api/v1/monitor` snapshot.
pub const MONITOR_COST: i64 = 1 << 20;

/// How long a new expensive read waits for capacity before returning 503.
pub const READ_ADMIT_WAIT: Duration = Duration::from_millis(500);

/// `Retry-After` seconds advertised on 503 refusals.
pub const READ_RETRY_AFTER_SECS: u64 = 1;

/// TTL for request-scoped coalesced metrics results.
pub const METRICS_CACHE_TTL: Duration = Duration::from_secs(3);

/// TTL for request-scoped coalesced monitor snapshots.
pub const MONITOR_TTL: Duration = Duration::from_secs(3);

/// Maximum number of child processes sampled by `/api/v1/monitor`.
pub const MONITOR_LIMIT: usize = 256;

/// Error returned when the admission gate refuses a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ReadGateError {
    #[error("expensive reads are at capacity")]
    Busy,
}

/// Snapshot of current and peak gate counters for diagnostics and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadGateStats {
    pub inflight: usize,
    pub downloads: usize,
    pub bytes: i64,
    pub waiting: usize,
    pub peak_inflight: usize,
    pub peak_bytes: i64,
}

struct GateState {
    inflight: usize,
    downloads: usize,
    bytes: i64,
    waiting: usize,
    peak_inflight: usize,
    peak_bytes: i64,
}

struct ReadGateInner {
    state: Mutex<GateState>,
    notify: Notify,
    slots: usize,
    budget: i64,
    max_waiters: usize,
    max_downloads: usize,
}

/// Slot count + byte budget admission gate with a bounded wait queue and
/// download cap reservation.
pub struct ReadGate {
    inner: Arc<ReadGateInner>,
    work_timeout: Duration,
}

/// RAII permit representing one admitted expensive read.
///
/// Dropping the permit releases its slot, byte reservation, and download count
/// (if applicable), and wakes waiting tasks.
pub struct ReadPermit {
    inner: Arc<ReadGateInner>,
    cost: i64,
    download: bool,
}

impl Drop for ReadPermit {
    fn drop(&mut self) {
        {
            let mut st = self.inner.state.lock();
            st.inflight = st.inflight.saturating_sub(1);
            if self.download {
                st.downloads = st.downloads.saturating_sub(1);
            }
            st.bytes -= self.cost;
        }
        // Notify outside the state lock to preserve strict lock ordering
        // (`state` -> `notify`) and minimize contention.
        self.inner.notify.notify_waiters();
    }
}

/// Cancellation-safe RAII guard ensuring `st.waiting` is decremented if an
/// `acquire` future is dropped mid-await or returns on timeout.
struct WaiterGuard<'a> {
    inner: &'a ReadGateInner,
    active: bool,
}

impl<'a> WaiterGuard<'a> {
    fn new(inner: &'a ReadGateInner) -> Self {
        Self {
            inner,
            active: false,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut st = self.inner.state.lock();
            st.waiting = st.waiting.saturating_sub(1);
            self.active = false;
        }
    }
}

impl ReadGate {
    /// Creates a new `ReadGate`. Zero values select the Go defaults.
    pub fn new(slots: usize, budget_bytes: i64, work_timeout: Duration) -> Arc<ReadGate> {
        let slots = if slots == 0 {
            DEFAULT_READ_SLOTS
        } else {
            slots
        };
        let budget = if budget_bytes <= 0 {
            DEFAULT_READ_BUDGET_BYTES
        } else {
            budget_bytes
        };
        let work_timeout = if work_timeout.is_zero() {
            DEFAULT_READ_WORK_TIMEOUT
        } else {
            work_timeout
        };
        let max_waiters = slots.saturating_mul(4);
        let max_downloads = 1.max(slots.saturating_sub(1));

        Arc::new(Self {
            inner: Arc::new(ReadGateInner {
                state: Mutex::new(GateState {
                    inflight: 0,
                    downloads: 0,
                    bytes: 0,
                    waiting: 0,
                    peak_inflight: 0,
                    peak_bytes: 0,
                }),
                notify: Notify::new(),
                slots,
                budget,
                max_waiters,
                max_downloads,
            }),
            work_timeout,
        })
    }

    /// Reserves one slot and `cost` bytes, waiting up to `wait`.
    ///
    /// Rules (matching Go's `readGate.acquireKind`):
    /// - If `download && downloads >= max(1, slots - 1)`, refuses immediately
    ///   with `ReadGateError::Busy` without queuing (downloads hold their slot
    ///   for their full duration, so at least one slot stays available for
    ///   normal diagnostic reads whenever `slots > 1`).
    /// - Admits immediately if `inflight < slots && (inflight == 0 || bytes + cost <= budget)`.
    ///   When `inflight == 0`, an oversized single request is always admitted
    ///   so an undersized budget cannot lock out all reads.
    /// - Otherwise, if `wait.is_zero()` or `waiting >= 4 * slots`, refuses
    ///   immediately with `ReadGateError::Busy`.
    /// - Otherwise waits for a permit release up to `wait`. Cancellation-safe:
    ///   dropping the returned future cleanly decrements `waiting`.
    pub async fn acquire(
        &self,
        cost: i64,
        wait: Duration,
        download: bool,
    ) -> Result<ReadPermit, ReadGateError> {
        let cost = cost.max(0);
        let mut deadline: Option<Instant> = None;
        let mut guard = WaiterGuard::new(&self.inner);

        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);

            {
                let mut st = self.inner.state.lock();
                if guard.active {
                    st.waiting = st.waiting.saturating_sub(1);
                    guard.disarm();
                }

                if download && st.downloads >= self.inner.max_downloads {
                    return Err(ReadGateError::Busy);
                }

                if st.inflight < self.inner.slots
                    && (st.inflight == 0 || st.bytes.saturating_add(cost) <= self.inner.budget)
                {
                    st.inflight += 1;
                    if download {
                        st.downloads += 1;
                    }
                    st.bytes += cost;
                    if st.bytes > st.peak_bytes {
                        st.peak_bytes = st.bytes;
                    }
                    if st.inflight > st.peak_inflight {
                        st.peak_inflight = st.inflight;
                    }
                    return Ok(ReadPermit {
                        inner: Arc::clone(&self.inner),
                        cost,
                        download,
                    });
                }

                if wait.is_zero() || st.waiting >= self.inner.max_waiters {
                    return Err(ReadGateError::Busy);
                }

                if let Some(dl) = deadline {
                    if Instant::now() >= dl {
                        return Err(ReadGateError::Busy);
                    }
                }

                st.waiting += 1;
                guard.active = true;
                // Register in Notify's waiter list BEFORE dropping `st` so a
                // concurrent `ReadPermit::drop` cannot race and lose the wakeup.
                notified.as_mut().enable();
            }

            let dl = *deadline.get_or_insert_with(|| Instant::now() + wait);
            if tokio::time::timeout_at(dl, notified).await.is_err() {
                return Err(ReadGateError::Busy);
            }
        }
    }

    /// Per-request work timeout configured for this gate.
    pub fn work_timeout(&self) -> Duration {
        self.work_timeout
    }

    /// `Retry-After` header value in seconds advertised on 503 refusals.
    pub fn retry_after_secs(&self) -> u64 {
        READ_RETRY_AFTER_SECS
    }

    /// Configured concurrency slot limit.
    pub fn slots(&self) -> usize {
        self.inner.slots
    }

    /// Configured byte budget.
    pub fn budget_bytes(&self) -> i64 {
        self.inner.budget
    }

    /// Configured maximum queued waiters (`4 * slots`).
    pub fn max_waiters(&self) -> usize {
        self.inner.max_waiters
    }

    /// Configured maximum concurrent downloads (`max(1, slots - 1)`).
    pub fn max_downloads(&self) -> usize {
        self.inner.max_downloads
    }

    /// Returns a point-in-time snapshot of gate counters.
    pub fn stats(&self) -> ReadGateStats {
        let st = self.inner.state.lock();
        ReadGateStats {
            inflight: st.inflight,
            downloads: st.downloads,
            bytes: st.bytes,
            waiting: st.waiting,
            peak_inflight: st.peak_inflight,
            peak_bytes: st.peak_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_constants_match_go() {
        assert_eq!(DEFAULT_READ_SLOTS, 4);
        assert_eq!(DEFAULT_READ_BUDGET_BYTES, 32 << 20);
        assert_eq!(DEFAULT_READ_WORK_TIMEOUT, Duration::from_secs(20));
        assert_eq!(MIN_READ_BUDGET_BYTES, 8 << 20);
        assert_eq!(LOG_PAGE_COST, 4 << 20);
        assert_eq!(RAW_PAGE_COST, 4 << 20);
        assert_eq!(METRICS_COST, 8 << 20);
        assert_eq!(MONITOR_COST, 1 << 20);
        assert_eq!(READ_ADMIT_WAIT, Duration::from_millis(500));
        assert_eq!(READ_RETRY_AFTER_SECS, 1);

        let gate = ReadGate::new(0, 0, Duration::ZERO);
        assert_eq!(gate.slots(), DEFAULT_READ_SLOTS);
        assert_eq!(gate.budget_bytes(), DEFAULT_READ_BUDGET_BYTES);
        assert_eq!(gate.work_timeout(), DEFAULT_READ_WORK_TIMEOUT);
        assert_eq!(gate.retry_after_secs(), READ_RETRY_AFTER_SECS);
        assert_eq!(gate.max_waiters(), 16);
        assert_eq!(gate.max_downloads(), 3);
    }

    #[tokio::test]
    async fn limits_slots_and_bytes_and_wakes_waiter_on_drop() {
        let gate = ReadGate::new(2, 64 << 20, Duration::from_secs(5));
        let p1 = gate.acquire(LOG_PAGE_COST, Duration::ZERO, false).await.unwrap();
        let p2 = gate.acquire(LOG_PAGE_COST, Duration::ZERO, false).await.unwrap();

        // Third slot refused immediately when wait == 0.
        assert_eq!(
            gate.acquire(LOG_PAGE_COST, Duration::ZERO, false)
                .await
                .err(),
            Some(ReadGateError::Busy)
        );

        // Short wait times out promptly with Busy.
        let start = Instant::now();
        assert_eq!(
            gate.acquire(LOG_PAGE_COST, Duration::from_millis(60), false)
                .await
                .err(),
            Some(ReadGateError::Busy)
        );
        assert!(start.elapsed() >= Duration::from_millis(45));
        assert!(start.elapsed() < Duration::from_secs(1));

        // Queued waiter is admitted as soon as p1 is dropped.
        let gate_clone = Arc::clone(&gate);
        let waiter = tokio::spawn(async move {
            let p = gate_clone
                .acquire(LOG_PAGE_COST, Duration::from_secs(5), false)
                .await?;
            drop(p);
            Ok::<(), ReadGateError>(())
        });

        while gate.stats().waiting == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        drop(p1);

        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter should complete promptly")
            .expect("waiter task should not panic")
            .expect("waiter should be admitted");

        drop(p2);
        let st = gate.stats();
        assert_eq!(st.inflight, 0);
        assert_eq!(st.bytes, 0);
        assert_eq!(st.waiting, 0);
        assert_eq!(st.peak_inflight, 2);
        assert_eq!(st.peak_bytes, 2 * LOG_PAGE_COST);
    }

    #[tokio::test]
    async fn byte_budget_binds_and_inflight_zero_exempts_oversized_request() {
        let gate = ReadGate::new(8, 8 << 20, Duration::from_secs(5));
        let a = gate.acquire(4 << 20, Duration::ZERO, false).await.unwrap();
        let b = gate.acquire(4 << 20, Duration::ZERO, false).await.unwrap();

        // Slots remain (2 < 8), but budget (8 MiB) is full.
        assert_eq!(
            gate.acquire(4 << 20, Duration::ZERO, false).await.err(),
            Some(ReadGateError::Busy)
        );

        drop(a);
        drop(b);

        // When inflight == 0, an oversized request (64 MiB > 8 MiB budget) is admitted.
        let huge = gate
            .acquire(64 << 20, Duration::ZERO, false)
            .await
            .expect("oversized request on idle gate must be admitted");
        assert_eq!(gate.stats().inflight, 1);
        assert_eq!(gate.stats().bytes, 64 << 20);

        // While the oversized request holds the gate, even a 1-byte request is blocked.
        assert_eq!(
            gate.acquire(1, Duration::ZERO, false).await.err(),
            Some(ReadGateError::Busy)
        );

        drop(huge);
        assert_eq!(gate.stats().inflight, 0);
        assert_eq!(gate.stats().bytes, 0);
    }

    #[tokio::test]
    async fn download_cap_reserves_slot_for_normal_reads_and_refuses_immediately() {
        let gate = ReadGate::new(4, 1 << 30, Duration::from_secs(5));
        assert_eq!(gate.max_downloads(), 3);

        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(gate.acquire(1, Duration::ZERO, true).await.unwrap());
        }

        // 4th download is refused immediately even with a long wait!
        let start = Instant::now();
        assert_eq!(
            gate.acquire(1, Duration::from_secs(60), true).await.err(),
            Some(ReadGateError::Busy)
        );
        assert!(start.elapsed() < Duration::from_millis(200));

        // Normal diagnostic read still succeeds in the reserved 4th slot.
        let diag = gate
            .acquire(1, Duration::ZERO, false)
            .await
            .expect("diagnostic read must fit beside max downloads");
        drop(diag);

        // Dropping one download frees a download slot.
        held.pop();
        let next_dl = gate.acquire(1, Duration::ZERO, true).await.unwrap();
        assert_eq!(
            gate.acquire(1, Duration::ZERO, true).await.err(),
            Some(ReadGateError::Busy)
        );
        drop(next_dl);
        drop(held);

        let st = gate.stats();
        assert_eq!(st.inflight, 0);
        assert_eq!(st.downloads, 0);
        assert_eq!(st.bytes, 0);

        // Single-slot gate still permits one download (`max(1, 1 - 1) == 1`).
        let one = ReadGate::new(1, 1 << 30, Duration::from_secs(5));
        assert_eq!(one.max_downloads(), 1);
        let dl = one.acquire(1, Duration::ZERO, true).await.unwrap();
        assert_eq!(
            one.acquire(1, Duration::from_secs(60), true).await.err(),
            Some(ReadGateError::Busy)
        );
        drop(dl);
        assert_eq!(one.stats().downloads, 0);
    }

    #[tokio::test]
    async fn bounds_waiters_and_cleans_up_on_cancellation() {
        let gate = ReadGate::new(1, 1 << 20, Duration::from_secs(5));
        assert_eq!(gate.max_waiters(), 4);
        let hold = gate.acquire(1, Duration::ZERO, false).await.unwrap();

        let mut handles = Vec::new();
        for _ in 0..gate.max_waiters() {
            let g = Arc::clone(&gate);
            handles.push(tokio::spawn(async move {
                let _ = g.acquire(1, Duration::from_secs(60), false).await;
            }));
        }

        while gate.stats().waiting < gate.max_waiters() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // Wait queue is full: 5th waiter is refused immediately, not parked.
        let start = Instant::now();
        assert_eq!(
            gate.acquire(1, Duration::from_secs(60), false).await.err(),
            Some(ReadGateError::Busy)
        );
        assert!(start.elapsed() < Duration::from_millis(200));

        // Abort all parked waiters and verify WaiterGuard decrements `waiting` to 0.
        for h in &handles {
            h.abort();
        }
        for h in handles {
            let _ = h.await;
        }
        assert_eq!(gate.stats().waiting, 0);

        // Gate remains fully usable after cancellations.
        drop(hold);
        let p = gate.acquire(1, Duration::ZERO, false).await.unwrap();
        drop(p);
        assert_eq!(gate.stats().inflight, 0);
    }

    #[tokio::test]
    async fn waiter_woken_for_insufficient_budget_keeps_waiting_until_freed() {
        // Gate with 4 slots and 8 MiB budget:
        // Two 4 MiB reads fill the budget. A 8 MiB waiter queues.
        // Dropping only one 4 MiB read frees 4 MiB (still not enough for 8 MiB).
        // Dropping the second 4 MiB read frees the rest and admits the 8 MiB waiter.
        let gate = ReadGate::new(4, 8 << 20, Duration::from_secs(5));
        let p1 = gate.acquire(4 << 20, Duration::ZERO, false).await.unwrap();
        let p2 = gate.acquire(4 << 20, Duration::ZERO, false).await.unwrap();

        let g = Arc::clone(&gate);
        let waiter = tokio::spawn(async move {
            let p = g
                .acquire(8 << 20, Duration::from_secs(2), false)
                .await
                .expect("waiter should succeed once both permits drop");
            drop(p);
        });

        while gate.stats().waiting == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        drop(p1);
        // Give the waiter a chance to wake, see 4+8 > 8, and re-park.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(gate.stats().inflight, 1);
        assert_eq!(gate.stats().waiting, 1);

        drop(p2);
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter should complete")
            .expect("waiter task should not panic");

        let st = gate.stats();
        assert_eq!(st.inflight, 0);
        assert_eq!(st.bytes, 0);
        assert_eq!(st.waiting, 0);
    }

    #[tokio::test]
    async fn download_waiter_refused_if_download_cap_reached_while_waiting() {
        // slots = 2 => max_downloads = 1.
        // Fill both slots with normal reads so downloads == 0 < 1.
        let gate = ReadGate::new(2, 64 << 20, Duration::from_secs(5));
        let n1 = gate.acquire(1, Duration::ZERO, false).await.unwrap();
        let n2 = gate.acquire(1, Duration::ZERO, false).await.unwrap();

        // A download request queues because slots are full while downloads < max_downloads.
        let g = Arc::clone(&gate);
        let dl_waiter = tokio::spawn(async move {
            g.acquire(1, Duration::from_secs(5), true).await
        });

        while gate.stats().waiting == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        // Release both normal reads; one download acquires, the other gets refused.
        // To deterministically test the cap-reached-while-waiting path, drop n1,
        // wait until dl_waiter or a direct download takes the single download slot.
        // Actually, drop n1 and immediately acquire a download synchronously if possible,
        // or queue two downloads and drop n1: one wins, the other wakes and hits max_downloads.
        let g2 = Arc::clone(&gate);
        let dl_waiter2 = tokio::spawn(async move {
            g2.acquire(1, Duration::from_secs(5), true).await
        });
        while gate.stats().waiting < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        drop(n1);
        let (r1, r2) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(dl_waiter, dl_waiter2)
        })
        .await
        .expect("both download waiters should resolve promptly");
        let r1 = r1.unwrap();
        let r2 = r2.unwrap();
        // Exactly one download won the single download slot; the other was refused immediately.
        assert_ne!(r1.is_ok(), r2.is_ok());
        assert_eq!(r1.is_err() || r2.is_err(), true);
        drop(r1);
        drop(r2);
        drop(n2);

        let st = gate.stats();
        assert_eq!(st.inflight, 0);
        assert_eq!(st.downloads, 0);
        assert_eq!(st.waiting, 0);
    }

    #[tokio::test]
    async fn concurrent_mixed_load_stays_within_bounds() {
        let gate = ReadGate::new(3, 16 << 20, Duration::from_secs(5));
        let mut tasks = Vec::new();
        for id in 0..16usize {
            let g = Arc::clone(&gate);
            tasks.push(tokio::spawn(async move {
                let mut ok = 0usize;
                let mut busy = 0usize;
                for iter in 0..10usize {
                    let (cost, download) = match (id + iter) % 3 {
                        0 => (METRICS_COST, false),
                        1 => (LOG_PAGE_COST, false),
                        _ => (RAW_PAGE_COST, true),
                    };
                    match g.acquire(cost, Duration::from_millis(10), download).await {
                        Ok(permit) => {
                            ok += 1;
                            tokio::time::sleep(Duration::from_millis(2)).await;
                            drop(permit);
                        }
                        Err(ReadGateError::Busy) => {
                            busy += 1;
                        }
                    }
                }
                (ok, busy)
            }));
        }

        let mut total_ok = 0usize;
        let mut total_busy = 0usize;
        for t in tasks {
            let (ok, busy) = t.await.unwrap();
            total_ok += ok;
            total_busy += busy;
        }

        assert!(total_ok > 0);
        assert!(total_ok + total_busy == 160);
        let st = gate.stats();
        assert_eq!(st.inflight, 0);
        assert_eq!(st.downloads, 0);
        assert_eq!(st.bytes, 0);
        assert_eq!(st.waiting, 0);
        assert!(st.peak_inflight <= 3);
        assert!(st.peak_bytes <= 16 << 20);
    }
}
