//! Threads for run-log file I/O (ADR-27).
//!
//! A write to a stalled disk blocks its thread for as long as the stall lasts,
//! and one blocked worker is enough to stop a Tokio runtime's timers and I/O.
//! Everything that opens, writes, seals or reads a run's log files therefore
//! runs on this small runtime of its own. The main runtime (scheduler, process
//! control, API, metadata) only waits for it, and never without a limit.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::runtime::{Handle, Runtime};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::profile::Profile;
use crate::{log_error, log_warn};

/// Async threads (pipe pumps, system lines, seals) with batched durability. One
/// stores about 400 MB/s and costs the fewest context switches at normal load.
const LOG_THREADS: usize = 1;

/// The same with `durability = "frame"`, where each write waits for an fsync and
/// several of those make progress at once. Never more than CPUs.
const FRAME_SYNC_LOG_THREADS: usize = 4;

/// Blocking threads: log readers and log maintenance passes. Idle ones exit.
#[allow(dead_code)]
const LOG_BLOCKING_THREADS: usize = 8;

/// How long a caller waits for a log before asking whether it makes progress.
const PROBE_AFTER: Duration = Duration::from_secs(1);

/// How long that question may stay unanswered.
const STALL_AFTER: Duration = Duration::from_secs(2);

/// Wait limit for each log while the threads are known to be stalled.
const STALLED_WAIT: Duration = Duration::from_millis(100);

/// Finished runs whose log may be stuck behind a stall before new runs stop
/// queueing theirs. Each holds two pipes, one file and a small writer.
const MAX_STUCK_LOGS: i64 = 64;

/// Outcome of [`LogIo::wait`].
#[derive(Debug)]
pub enum Waited<T> {
    Done(T),
    /// The sender is gone without an answer.
    Lost,
    /// The log's task, or every log thread, is stuck.
    Stalled,
    /// The task answers, but its result did not come within the limit.
    TimedOut,
}

pub struct LogIo {
    rt: Option<Runtime>,
    handle: Handle,
    worker_threads: usize,
    probe_after: Duration,
    stall_after: Duration,
    /// One probe at a time, however many runs are waiting.
    probing: AtomicBool,
    stalled: watch::Sender<bool>,
    stuck: AtomicI64,
    #[cfg(test)]
    hold_clock: AtomicBool,
}

impl LogIo {
    pub fn threads_for(frame_sync: bool) -> usize {
        if frame_sync {
            let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
            cpus.min(FRAME_SYNC_LOG_THREADS)
        } else {
            LOG_THREADS
        }
    }

    pub fn new(frame_sync: bool) -> Arc<Self> {
        Self::new_with_profile(frame_sync, Profile::Default)
    }

    pub fn new_with_profile(frame_sync: bool, profile: Profile) -> Arc<Self> {
        Self::with_profile(
            Self::threads_for(frame_sync),
            PROBE_AFTER,
            STALL_AFTER,
            profile,
        )
    }

    pub fn worker_threads(&self) -> usize {
        self.worker_threads
    }

    #[cfg(test)]
    pub(crate) fn with(threads: usize, probe_after: Duration, stall_after: Duration) -> Arc<Self> {
        Self::with_profile(threads, probe_after, stall_after, Profile::Default)
    }

    pub(crate) fn with_profile(
        threads: usize,
        probe_after: Duration,
        stall_after: Duration,
        profile: Profile,
    ) -> Arc<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .max_blocking_threads(profile.logio_max_blocking_threads())
            .thread_name("minicrond-log")
            .thread_stack_size(profile.thread_stack_size())
            .thread_keep_alive(profile.main_thread_keep_alive(1))
            .enable_io()
            .enable_time()
            .build()
            .expect("start log threads");
        Arc::new(Self {
            handle: rt.handle().clone(),
            rt: Some(rt),
            worker_threads: threads,
            probe_after,
            stall_after,
            probing: AtomicBool::new(false),
            stalled: watch::Sender::new(false),
            stuck: AtomicI64::new(0),
            #[cfg(test)]
            hold_clock: AtomicBool::new(false),
        })
    }

    pub fn spawn<F>(&self, task: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(task)
    }

    pub fn spawn_blocking<F, R>(&self, work: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        #[cfg(test)]
        if self.hold_clock.load(Ordering::Relaxed) {
            let inner = self.handle.clone();
            return tokio::task::spawn_blocking(move || {
                let (tx, rx) = std::sync::mpsc::channel();
                inner.spawn_blocking(move || {
                    let _ = tx.send(work());
                });
                rx.recv().expect("log thread work panicked")
            });
        }
        self.handle.spawn_blocking(work)
    }

    /// Keeps a paused test clock from running ahead of `spawn_blocking` work.
    /// Tokio only does that for blocking calls of the paused runtime itself.
    #[cfg(test)]
    pub(crate) fn hold_paused_clock(&self) {
        self.hold_clock.store(true, Ordering::Relaxed);
    }

    pub fn is_stalled(&self) -> bool {
        *self.stalled.borrow()
    }

    /// Resolves once the threads take work (at once unless they are stalled).
    pub async fn recovered(&self) {
        let _ = self.stalled.subscribe().wait_for(|stalled| !*stalled).await;
    }

    /// Reports whether a new run should hold its log back until `recovered`,
    /// so that a long stall cannot pile up logs without limit.
    pub fn backlog_full(&self) -> bool {
        self.stuck.load(Ordering::Relaxed) >= MAX_STUCK_LOGS && self.is_stalled()
    }

    /// Waits for a log task's result for at most `limit`, or only until it is
    /// clear that the task is stuck. `ask` passes the task a question, which it
    /// answers unless it is blocked.
    pub async fn wait<T>(
        self: &Arc<Self>,
        rx: &mut oneshot::Receiver<T>,
        limit: Duration,
        ask: impl FnOnce(oneshot::Sender<()>),
    ) -> Waited<T> {
        fn answer<T>(res: Result<T, oneshot::error::RecvError>) -> Waited<T> {
            res.map_or(Waited::Lost, Waited::Done)
        }
        let deadline = tokio::time::Instant::now() + limit;
        let mut stalled = self.stalled.subscribe();
        let known = *stalled.borrow();
        let first = if known { STALLED_WAIT } else { self.probe_after };
        if let Ok(res) = tokio::time::timeout(first.min(limit), &mut *rx).await {
            return answer(res);
        }
        if known {
            return Waited::Stalled;
        }
        self.probe();
        let (ask_tx, ask_rx) = oneshot::channel();
        ask(ask_tx);
        let silent = async {
            if tokio::time::timeout(self.stall_after, ask_rx).await.is_ok() {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            res = &mut *rx => answer(res),
            _ = stalled.wait_for(|stalled| *stalled) => Waited::Stalled,
            _ = silent => Waited::Stalled,
            _ = tokio::time::sleep_until(deadline) => Waited::TimedOut,
        }
    }

    /// Gives up on a log. Returns its result if it came just now; otherwise the
    /// task owes a [`LogIo::unstuck`] when its own send fails.
    pub fn abandon<T>(&self, rx: &mut oneshot::Receiver<T>) -> Option<T> {
        rx.close();
        let late = rx.try_recv().ok();
        if late.is_none() {
            self.stuck.fetch_add(1, Ordering::Relaxed);
        }
        late
    }

    /// An abandoned log got finished after all.
    pub fn unstuck(&self) {
        self.stuck.fetch_sub(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn fill_backlog(&self) {
        self.stuck.fetch_add(MAX_STUCK_LOGS, Ordering::Relaxed);
    }

    /// Asks the log threads for a sign of life. `stalled` turns true when none
    /// comes in time, and false again as soon as a thread is free.
    fn probe(self: &Arc<Self>) {
        if self.probing.swap(true, Ordering::AcqRel) {
            return;
        }
        let io = Arc::clone(self);
        tokio::spawn(async move {
            let mut sign = io.handle.spawn(async {});
            if tokio::time::timeout(io.stall_after, &mut sign).await.is_err() {
                log_error!(
                    "log storage is stalled; runs continue and finish without waiting for their logs"
                );
                io.stalled.send_replace(true);
                let _ = sign.await;
                io.stalled.send_replace(false);
                log_warn!("log storage answers again");
            }
            io.probing.store(false, Ordering::Release);
        });
    }
}

impl Drop for LogIo {
    fn drop(&mut self) {
        // Never waits: a thread may be stuck in a write, and this may run on a
        // runtime thread.
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn quick() -> Arc<LogIo> {
        LogIo::with(2, Duration::from_millis(30), Duration::from_millis(80))
    }

    fn answers(ask: oneshot::Sender<()>) {
        let _ = ask.send(());
    }

    /// Blocks both log threads until the returned senders are dropped.
    fn block(io: &LogIo) -> Vec<mpsc::Sender<()>> {
        (0..2)
            .map(|_| {
                let (tx, rx) = mpsc::channel::<()>();
                let (up_tx, up_rx) = mpsc::channel::<()>();
                io.spawn(async move {
                    let _ = up_tx.send(());
                    let _ = rx.recv();
                });
                up_rx.recv().unwrap();
                tx
            })
            .collect()
    }

    #[tokio::test]
    async fn wait_tells_a_stall_from_a_slow_result() {
        let io = quick();
        let (tx, mut rx) = oneshot::channel::<u8>();
        let slow = io.wait(&mut rx, Duration::from_millis(300), answers).await;
        assert!(matches!(slow, Waited::TimedOut), "{slow:?}");

        // Only this log is stuck: the threads are fine.
        let mut asked = None;
        let silent = io.wait(&mut rx, Duration::from_secs(20), |ask| asked = Some(ask)).await;
        assert!(matches!(silent, Waited::Stalled), "{silent:?}");
        assert!(!io.is_stalled());

        let blocked = block(&io);
        let stalled = io.wait(&mut rx, Duration::from_secs(20), answers).await;
        assert!(matches!(stalled, Waited::Stalled), "{stalled:?}");
        assert!(io.is_stalled());

        drop(blocked);
        tokio::time::timeout(Duration::from_secs(5), io.recovered()).await.expect("recovery");
        tx.send(7).unwrap();
        assert!(matches!(io.wait(&mut rx, Duration::from_secs(5), answers).await, Waited::Done(7)));
    }

    #[tokio::test]
    async fn backlog_counts_only_abandoned_logs() {
        let io = quick();
        let blocked = block(&io);
        let mut senders = Vec::new();
        for _ in 0..MAX_STUCK_LOGS {
            assert!(!io.backlog_full());
            let (tx, mut rx) = oneshot::channel::<u8>();
            assert!(matches!(io.wait(&mut rx, Duration::from_secs(20), answers).await, Waited::Stalled));
            assert!(io.abandon(&mut rx).is_none());
            senders.push(tx);
        }
        assert!(io.backlog_full());

        // A result that arrives while the caller gives up is not lost.
        let (tx, mut rx) = oneshot::channel::<u8>();
        tx.send(3).unwrap();
        assert_eq!(io.abandon(&mut rx), Some(3));

        drop(blocked);
        for tx in senders {
            assert!(tx.send(1).is_err());
            io.unstuck();
        }
        assert_eq!(io.stuck.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn threads_for_matches_durability_bounds() {
        assert_eq!(LogIo::threads_for(false), LOG_THREADS);
        let frame_threads = LogIo::threads_for(true);
        assert!((1..=FRAME_SYNC_LOG_THREADS).contains(&frame_threads));
        let io = LogIo::with(2, Duration::from_millis(30), Duration::from_millis(80));
        assert_eq!(io.worker_threads(), 2);
    }
}
