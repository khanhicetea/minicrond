//! Bounded async alert dispatcher routing terminal run alerts to delivery channels.
//!
//! Ported from Go's `internal/alerts/alerts.go` with zero-viewer efficiency:
//! no OS threads, timers, or wakeups are created until the first delivery or
//! drop observation arrives.

use std::collections::{HashMap, VecDeque};
use std::fmt::{self, Write as _};
use std::io::Read as _;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};

use crate::fault;
use crate::model::{
    AlertChannel, Definition, Run, WorkerExhaustion, ALERT_STATUSES, DEFAULT_NOTIFY_ON, KIND_WORKER,
};

const TELEGRAM_API: &str = "https://api.telegram.org";
const TELEGRAM_TIMEOUT: Duration = Duration::from_secs(10);
const TELEGRAM_RESPONSE_LIMIT: u64 = 64 << 10;

const QUEUE_CAP: usize = 256;
const WORK_CAP: usize = 256;
const MAX_BATCH_ITEMS: usize = 256;
const MAX_TELEGRAM_BATCH_BYTES: usize = 3500;
const SENDER_WORKERS: usize = 4;
const SEND_ATTEMPTS: usize = 3;

/// Bounds the in-memory ring of drop observations awaiting a database write.
/// Further drops overwrite the oldest entry and increment an overflow counter.
pub const MAX_DROP_OBSERVATIONS: usize = 256;

/// Outbound alert transport.
pub trait Channel: Send + Sync {
    fn send(&self, alert: &Alert) -> Result<(), String>;
    fn identity(&self) -> usize;
}

/// Transport-neutral payload for a run whose status a channel delivers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Alert {
    /// Retained for single-run transports.
    pub run: Run,
    /// Populated for batched delivery.
    pub runs: Vec<Run>,
}

/// One observed change in an alert delivery's status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AlertRecord {
    pub run_id: String,
    pub channel: String,
    pub status: String,
    pub attempts: i64,
    pub reason: String,
}

/// Persists a group of delivery observations, ideally in one transaction.
/// Observations for one delivery arrive in order.
pub type RecordFunc = Arc<dyn Fn(Vec<AlertRecord>) -> Result<(), String> + Send + Sync>;

/// Bitset over [`ALERT_STATUSES`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct StatusSet(u8);

impl StatusSet {
    fn from_strings(statuses: &[String]) -> Self {
        let mut bits = 0u8;
        for (i, &status) in ALERT_STATUSES.iter().enumerate() {
            if statuses.iter().any(|s| s == status) {
                bits |= 1u8 << i;
            }
        }
        Self(bits)
    }

    fn from_strs(statuses: &[&str]) -> Self {
        let mut bits = 0u8;
        for (i, &status) in ALERT_STATUSES.iter().enumerate() {
            if statuses.contains(&status) {
                bits |= 1u8 << i;
            }
        }
        Self(bits)
    }

    fn has(self, status: &str) -> bool {
        ALERT_STATUSES
            .iter()
            .position(|&s| s == status)
            .is_some_and(|i| (self.0 & (1u8 << i)) != 0)
    }
}

fn default_notify_on() -> StatusSet {
    StatusSet::from_strs(DEFAULT_NOTIFY_ON)
}

/// Validated set of immutable delivery channels awaiting an atomic swap into
/// the dispatcher.
pub struct Registry {
    channels: HashMap<String, Arc<dyn Channel>>,
    windows: HashMap<String, Duration>,
    notify_on: HashMap<String, StatusSet>,
}

/// Builds an immutable in-memory registry from stored channels.
pub fn prepare(configs: &[AlertChannel]) -> Result<Registry, String> {
    let mut channels: HashMap<String, Arc<dyn Channel>> = HashMap::with_capacity(configs.len());
    let mut windows: HashMap<String, Duration> = HashMap::with_capacity(configs.len());
    let mut notify_on: HashMap<String, StatusSet> = HashMap::with_capacity(configs.len());

    for raw in configs {
        let mut cfg = raw.clone();
        if let Err(err) = cfg.normalize() {
            return Err(format!("alert channel {:?}: {}", cfg.name, err));
        }
        if channels.contains_key(&cfg.name) {
            return Err(format!("duplicate alert channel {:?}", cfg.name));
        }
        let window = Duration::from_secs(cfg.batch_window as u64);
        let statuses = StatusSet::from_strings(&cfg.notify_on);
        let channel: Arc<dyn Channel> = match cfg.channel_type.as_str() {
            "telegram" => Arc::new(TelegramChannel::new(
                cfg.bot_token,
                cfg.chat_id,
                cfg.disable_notification,
            )),
            other => {
                return Err(format!(
                    "alert channel {:?}: unsupported type {:?}",
                    cfg.name, other
                ));
            }
        };
        windows.insert(cfg.name.clone(), window);
        notify_on.insert(cfg.name.clone(), statuses);
        channels.insert(cfg.name, channel);
    }

    Ok(Registry {
        channels,
        windows,
        notify_on,
    })
}

/// Telegram Bot API outbound alert channel.
pub struct TelegramChannel {
    token: String,
    chat_id: String,
    disable_notification: bool,
    api_base: String,
    agent: ureq::Agent,
}

impl fmt::Debug for TelegramChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TelegramChannel")
            .field("token", &"[REDACTED]")
            .field("chat_id", &self.chat_id)
            .field("disable_notification", &self.disable_notification)
            .field("api_base", &self.api_base)
            .finish()
    }
}

impl TelegramChannel {
    pub fn new(token: String, chat_id: String, disable_notification: bool) -> Self {
        Self::with_api_base(token, chat_id, disable_notification, TELEGRAM_API)
    }

    pub fn with_api_base(
        token: String,
        chat_id: String,
        disable_notification: bool,
        api_base: impl Into<String>,
    ) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(TELEGRAM_TIMEOUT))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            token,
            chat_id,
            disable_notification,
            api_base: api_base.into(),
            agent,
        }
    }
}

impl Channel for TelegramChannel {
    fn send(&self, alert: &Alert) -> Result<(), String> {
        let endpoint = format!(
            "{}/bot{}/sendMessage",
            self.api_base.trim_end_matches('/'),
            self.token
        );
        let form_body = format!(
            "chat_id={}&disable_notification={}&text={}",
            form_urlencode(&self.chat_id),
            if self.disable_notification {
                "true"
            } else {
                "false"
            },
            form_urlencode(&format_alert(alert)),
        );

        let response = match self
            .agent
            .post(&endpoint)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .send(form_body.as_bytes())
        {
            Ok(resp) => resp,
            Err(_) => {
                // Transport errors can contain the request URL, which contains the bot
                // token. Do not propagate the provider error across this trust boundary.
                return Err("Telegram request failed".to_string());
            }
        };

        let status = response.status();
        let mut body = Vec::new();
        if response
            .into_body()
            .into_reader()
            .take(TELEGRAM_RESPONSE_LIMIT)
            .read_to_end(&mut body)
            .is_err()
        {
            return Err("reading Telegram response failed".to_string());
        }

        if !status.is_success() {
            return Err(format!("Telegram API returned {status}"));
        }

        if !body.is_empty() {
            #[derive(serde::Deserialize)]
            struct TelegramResponse {
                #[serde(default)]
                ok: bool,
            }
            match serde_json::from_slice::<TelegramResponse>(&body) {
                Ok(parsed) if parsed.ok => {}
                _ => return Err("Telegram API rejected the alert".to_string()),
            }
        }
        Ok(())
    }

    fn identity(&self) -> usize {
        self as *const Self as usize
    }
}

struct Delivery {
    channel: Arc<dyn Channel>,
    alert: Alert,
    name: String,
    window: Duration,
}

struct RegistryState {
    channels: HashMap<String, Arc<dyn Channel>>,
    windows: HashMap<String, Duration>,
    notify_on: HashMap<String, StatusSet>,
    closed: bool,
}

struct IntakeState {
    queue: VecDeque<Delivery>,
    drops: VecDeque<AlertRecord>,
    drop_overflow: usize,
    queue_closed: bool,
    cancelled: bool,
    batcher_spawned: bool,
}

struct WorkState {
    queue: VecDeque<Vec<Delivery>>,
    closed: bool,
    cancelled: bool,
    workers_spawned: usize,
    busy_workers: usize,
}

struct LifecycleState {
    active_threads: usize,
    handles: Vec<JoinHandle<()>>,
}

struct DispatcherInner {
    registry: RwLock<RegistryState>,
    intake: Mutex<IntakeState>,
    intake_cv: Condvar,
    work: Mutex<WorkState>,
    work_ready_cv: Condvar,
    work_space_cv: Condvar,
    /// Interrupts a worker's retry backoff. Separate from `work_ready_cv`: a
    /// sleeping worker must not take the wakeup meant for an idle one.
    cancel_cv: Condvar,
    lifecycle: Mutex<LifecycleState>,
    lifecycle_cv: Condvar,
    cancelled: AtomicBool,
    pending: AtomicI64,
    record: Option<RecordFunc>,
}

struct ThreadExitGuard(Arc<DispatcherInner>);

impl Drop for ThreadExitGuard {
    fn drop(&mut self) {
        let mut lc = self.0.lifecycle.lock();
        lc.active_threads = lc.active_threads.saturating_sub(1);
        if lc.active_threads == 0 {
            self.0.lifecycle_cv.notify_all();
        }
    }
}

struct BusyWorkerGuard<'a>(&'a DispatcherInner);

impl Drop for BusyWorkerGuard<'_> {
    fn drop(&mut self) {
        let mut w = self.0.work.lock();
        w.busy_workers = w.busy_workers.saturating_sub(1);
    }
}

/// Asynchronously delivers terminal run alerts with bounded queues, per-channel
/// batching, and zero idle threads when unused.
pub struct Dispatcher {
    inner: Arc<DispatcherInner>,
}

impl Dispatcher {
    /// Creates a dispatcher from stored channel configurations.
    /// No background threads are spawned until the first delivery or drop occurs.
    pub fn new(
        channels: &[AlertChannel],
        record: Option<RecordFunc>,
    ) -> Result<Arc<Dispatcher>, String> {
        let registry = prepare(channels)?;
        let inner = Arc::new(DispatcherInner {
            registry: RwLock::new(RegistryState {
                channels: registry.channels,
                windows: registry.windows,
                notify_on: registry.notify_on,
                closed: false,
            }),
            intake: Mutex::new(IntakeState {
                queue: VecDeque::new(),
                drops: VecDeque::new(),
                drop_overflow: 0,
                queue_closed: false,
                cancelled: false,
                batcher_spawned: false,
            }),
            intake_cv: Condvar::new(),
            work: Mutex::new(WorkState {
                queue: VecDeque::new(),
                closed: false,
                cancelled: false,
                workers_spawned: 0,
                busy_workers: 0,
            }),
            work_ready_cv: Condvar::new(),
            cancel_cv: Condvar::new(),
            work_space_cv: Condvar::new(),
            lifecycle: Mutex::new(LifecycleState {
                active_threads: 0,
                handles: Vec::new(),
            }),
            lifecycle_cv: Condvar::new(),
            cancelled: AtomicBool::new(false),
            pending: AtomicI64::new(0),
            record,
        });
        Ok(Arc::new(Dispatcher { inner }))
    }

    /// Atomically replaces the available delivery channels.
    pub fn reload(&self, configs: &[AlertChannel]) -> Result<(), String> {
        let registry = prepare(configs)?;
        self.apply(registry)
    }

    /// Installs a prepared registry. Deliveries already queued keep the channel
    /// instance they were queued with.
    pub fn apply(&self, registry: Registry) -> Result<(), String> {
        let mut reg = self.inner.registry.write();
        if reg.closed {
            return Err("alert dispatcher is closed".to_string());
        }
        reg.channels = registry.channels;
        reg.windows = registry.windows;
        reg.notify_on = registry.notify_on;
        Ok(())
    }

    /// Queues alerts for runs whose status a named channel delivers (`notify_on`).
    /// Runs on the run-completion path: never touches the database or blocks.
    pub fn notify(&self, run: &Run, def: &Definition) {
        let Some(alerts) = def.alerts.as_deref() else {
            return;
        };
        if alerts.is_empty() {
            return;
        }
        let reg = self.inner.registry.read();
        if reg.closed {
            return;
        }
        let mut should_spawn_batcher = false;
        for name in alerts {
            let notify_on = reg
                .notify_on
                .get(name)
                .copied()
                .unwrap_or_else(default_notify_on);
            if !notify_on.has(&run.status) {
                continue;
            }
            let record_name = delivery_record_name(name, run);
            let Some(channel) = reg.channels.get(name).cloned() else {
                if self
                    .inner
                    .observe_drop(&run.id, &record_name, "alert channel is unavailable")
                {
                    should_spawn_batcher = true;
                }
                continue;
            };
            let window = reg.windows.get(name).copied().unwrap_or_default();
            let delivery = Delivery {
                channel,
                alert: Alert {
                    run: run.clone(),
                    runs: Vec::new(),
                },
                name: name.clone(),
                window,
            };
            let mut intake = self.inner.intake.lock();
            if intake.queue_closed || intake.cancelled {
                continue;
            }
            if intake.queue.len() < QUEUE_CAP {
                self.inner.pending.fetch_add(1, Ordering::SeqCst);
                intake.queue.push_back(delivery);
            } else {
                push_drop(
                    &mut intake,
                    AlertRecord {
                        run_id: run.id.clone(),
                        channel: record_name,
                        status: "dropped".to_string(),
                        attempts: 0,
                        reason: "alert queue is full".to_string(),
                    },
                );
            }
            if !intake.batcher_spawned {
                intake.batcher_spawned = true;
                should_spawn_batcher = true;
            }
            self.inner.intake_cv.notify_one();
        }
        if should_spawn_batcher {
            // Spawn while holding `reg` read guard so `close()` cannot inspect
            // `lifecycle.active_threads` before the batcher is registered.
            self.inner.spawn_batcher();
        }
    }

    /// Queues a worker exhaustion supervision event through the bounded alert
    /// pipeline. The run-shaped payload is transport-only.
    pub fn notify_exhausted(&self, def: &Definition, outcome: &WorkerExhaustion) {
        let run = Run {
            id: outcome.last_run_id.clone(),
            job: def.name.clone(),
            kind: KIND_WORKER.to_string(),
            status: "exhausted".to_string(),
            end_reason: outcome.reason.clone(),
            ended_at: Some(outcome.at),
            ..Run::default()
        };
        self.notify(&run, def);
    }

    /// Returns the number of deliveries waiting for a batch window, queued for
    /// sending, or currently in flight.
    pub fn queue_depth(&self) -> i64 {
        self.inner.pending.load(Ordering::SeqCst)
    }

    /// Sends one synthetic test message without creating a run or waiting for a batch.
    pub fn test_channel(&self, name: &str) -> Result<(), String> {
        let channel = {
            let reg = self.inner.registry.read();
            if reg.closed {
                return Err("alert dispatcher is closed".to_string());
            }
            reg.channels.get(name).cloned()
        };
        let Some(channel) = channel else {
            return Err(format!("unknown alert channel {name:?}"));
        };
        let alert = Alert {
            run: Run {
                id: "test".to_string(),
                job: "test".to_string(),
                status: "test".to_string(),
                ..Run::default()
            },
            runs: Vec::new(),
        };
        match fault::call(|| channel.send(&alert)) {
            Ok(res) => res,
            Err(panic_err) => {
                crate::log_error!(
                    "sending test alert panicked",
                    "channel" => name,
                    "error" => &panic_err,
                    "stack" => &panic_err.stack,
                );
                Err(panic_err.to_string())
            }
        }
    }

    /// Drains queued deliveries up to `timeout`. If `timeout` expires before all
    /// deliveries finish, cancels remaining work and returns an error.
    pub fn close(&self, timeout: Duration) -> Result<(), String> {
        {
            let mut reg = self.inner.registry.write();
            reg.closed = true;
        }
        {
            let mut intake = self.inner.intake.lock();
            intake.queue_closed = true;
            self.inner.intake_cv.notify_all();
        }

        let deadline = Instant::now() + timeout;
        let mut handles_to_join = Vec::new();
        {
            let mut lc = self.inner.lifecycle.lock();
            if lc.active_threads > 0 && timeout.is_zero() {
                drop(lc);
                self.inner.cancel_all();
                return Err("alert dispatcher close timed out".to_string());
            }
            while lc.active_threads > 0 {
                if self
                    .inner
                    .lifecycle_cv
                    .wait_until(&mut lc, deadline)
                    .timed_out()
                {
                    break;
                }
            }
            if lc.active_threads > 0 {
                drop(lc);
                self.inner.cancel_all();
                return Err("alert dispatcher close timed out".to_string());
            }
            handles_to_join.append(&mut lc.handles);
        }

        self.inner.cancel_all();
        for handle in handles_to_join {
            let _ = handle.join();
        }
        Ok(())
    }
}

impl DispatcherInner {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn cancel_all(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        {
            let mut intake = self.intake.lock();
            intake.cancelled = true;
            self.intake_cv.notify_all();
        }
        {
            let mut work = self.work.lock();
            work.cancelled = true;
            self.work_ready_cv.notify_all();
            self.work_space_cv.notify_all();
            self.cancel_cv.notify_all();
        }
    }

    fn observe_drop(&self, run_id: &str, channel: &str, reason: &str) -> bool {
        let mut intake = self.intake.lock();
        if intake.queue_closed || intake.cancelled {
            return false;
        }
        push_drop(
            &mut intake,
            AlertRecord {
                run_id: run_id.to_string(),
                channel: channel.to_string(),
                status: "dropped".to_string(),
                attempts: 0,
                reason: reason.to_string(),
            },
        );
        let should_spawn = if !intake.batcher_spawned {
            intake.batcher_spawned = true;
            true
        } else {
            false
        };
        self.intake_cv.notify_one();
        should_spawn
    }

    fn spawn_batcher(self: &Arc<Self>) {
        let spawn_result = {
            let mut lc = self.lifecycle.lock();
            lc.active_threads += 1;
            let inner = Arc::clone(self);
            match std::thread::Builder::new()
                .name("minicrond-alert-batcher".to_string())
                .spawn(move || {
                    let _guard = ThreadExitGuard(Arc::clone(&inner));
                    inner.batch_loop();
                }) {
                Ok(handle) => {
                    lc.handles.push(handle);
                    Ok(())
                }
                Err(err) => {
                    lc.active_threads = lc.active_threads.saturating_sub(1);
                    if lc.active_threads == 0 {
                        self.lifecycle_cv.notify_all();
                    }
                    Err(err)
                }
            }
        };
        if let Err(err) = spawn_result {
            let mut intake = self.intake.lock();
            intake.batcher_spawned = false;
            crate::log_error!("spawning alert batcher thread failed", "error" => err);
        }
    }

    fn spawn_worker(self: &Arc<Self>) -> bool {
        let spawn_result = {
            let mut lc = self.lifecycle.lock();
            lc.active_threads += 1;
            let inner = Arc::clone(self);
            match std::thread::Builder::new()
                .name("minicrond-alert-worker".to_string())
                .spawn(move || {
                    let _guard = ThreadExitGuard(Arc::clone(&inner));
                    inner.worker_loop();
                }) {
                Ok(handle) => {
                    lc.handles.push(handle);
                    Ok(())
                }
                Err(err) => {
                    lc.active_threads = lc.active_threads.saturating_sub(1);
                    if lc.active_threads == 0 {
                        self.lifecycle_cv.notify_all();
                    }
                    Err(err)
                }
            }
        };
        match spawn_result {
            Ok(()) => true,
            Err(err) => {
                let mut w = self.work.lock();
                w.workers_spawned = w.workers_spawned.saturating_sub(1);
                crate::log_error!("spawning alert worker thread failed", "error" => err);
                false
            }
        }
    }

    fn flush_drops(&self) {
        let (records, overflow) = {
            let mut intake = self.intake.lock();
            let records: Vec<AlertRecord> = intake.drops.drain(..).collect();
            let overflow = intake.drop_overflow;
            intake.drop_overflow = 0;
            (records, overflow)
        };
        if overflow > 0 {
            crate::log_warn!(
                "alert drop observations discarded under overload",
                "count" => overflow,
            );
        }
        self.report_all(records);
    }

    fn report_all(&self, records: Vec<AlertRecord>) {
        let mut persistable = Vec::with_capacity(records.len());
        for record in records {
            if record.run_id.is_empty() {
                if record.status == "dropped" || record.status == "failed" {
                    crate::log_warn!(
                        "worker event alert delivery failed",
                        "channel" => &record.channel,
                        "status" => &record.status,
                        "reason" => &record.reason,
                    );
                }
                continue;
            }
            persistable.push(record);
        }
        let Some(record_fn) = self.record.as_ref() else {
            return;
        };
        if persistable.is_empty() || self.is_cancelled() {
            return;
        }
        let first_channel = persistable[0].channel.clone();
        let first_run = persistable[0].run_id.clone();
        let count = persistable.len();
        match fault::call(|| record_fn(persistable)) {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if !self.is_cancelled() {
                    crate::log_error!(
                        "recording alert delivery failed",
                        "channel" => &first_channel,
                        "run" => &first_run,
                        "records" => count,
                        "error" => &err,
                    );
                }
            }
            Err(panic_err) => {
                if !self.is_cancelled() {
                    crate::log_error!(
                        "recording alert delivery failed",
                        "channel" => &first_channel,
                        "run" => &first_run,
                        "records" => count,
                        "error" => &panic_err,
                        "stack" => &panic_err.stack,
                    );
                }
            }
        }
    }

    fn enqueue_work(self: &Arc<Self>, group: Vec<Delivery>) {
        let group_len = group.len() as i64;
        let mut should_spawn_worker = false;
        {
            let mut w = self.work.lock();
            while w.queue.len() >= WORK_CAP && !w.cancelled {
                self.work_space_cv.wait(&mut w);
            }
            if w.cancelled {
                self.pending.fetch_sub(group_len, Ordering::SeqCst);
                return;
            }
            w.queue.push_back(group);
            if w.workers_spawned < SENDER_WORKERS
                && w.busy_workers + w.queue.len() > w.workers_spawned
            {
                w.workers_spawned += 1;
                should_spawn_worker = true;
            }
            self.work_ready_cv.notify_one();
        }
        if should_spawn_worker && !self.spawn_worker() {
            // If zero workers exist because thread creation failed, drain the
            // queue so close() cannot stall forever.
            let mut w = self.work.lock();
            if w.workers_spawned == 0 {
                while let Some(dropped) = w.queue.pop_front() {
                    self.pending
                        .fetch_sub(dropped.len() as i64, Ordering::SeqCst);
                }
            }
        }
    }

    fn close_work(&self) {
        let mut w = self.work.lock();
        w.closed = true;
        self.work_ready_cv.notify_all();
    }

    fn batch_loop(self: &Arc<Self>) {
        struct PendingBatch {
            items: Vec<Delivery>,
            until: Instant,
        }

        let mut batches: HashMap<String, PendingBatch> = HashMap::new();

        let flush = |batches: &mut HashMap<String, PendingBatch>, key: &str| {
            let Some(p) = batches.remove(key) else {
                return;
            };
            let mut group: Vec<Delivery> = Vec::new();
            let mut length = "minicrond alerts\n".len();
            for item in p.items {
                let n = format_telegram(&item.alert.run).len() + 2;
                if !group.is_empty() && length + n > MAX_TELEGRAM_BATCH_BYTES {
                    self.enqueue_work(std::mem::take(&mut group));
                    length = "minicrond alerts\n".len();
                }
                group.push(item);
                length += n;
            }
            if !group.is_empty() {
                self.enqueue_work(group);
            }
        };

        let add = |batches: &mut HashMap<String, PendingBatch>, item: Delivery| {
            let name = item.name.clone();
            let now = Instant::now();
            let expired = batches
                .get(&name)
                .is_some_and(|p| !p.items.is_empty() && now >= p.until);
            if expired {
                flush(batches, &name);
            }
            let channel_changed = batches.get(&name).is_some_and(|p| {
                !p.items.is_empty() && !same_channel(&p.items[0].channel, &item.channel)
            });
            if channel_changed {
                flush(batches, &name);
            }
            let entry = batches.entry(name.clone()).or_insert_with(|| PendingBatch {
                items: Vec::new(),
                until: now + item.window,
            });
            if entry.items.is_empty() {
                entry.until = now + item.window;
            }
            entry.items.push(item);
            if entry.items.len() >= MAX_BATCH_ITEMS {
                flush(batches, &name);
            }
        };

        loop {
            enum Action {
                Cancelled,
                Drops(Vec<AlertRecord>, usize),
                Items(Vec<Delivery>),
                DrainAndExit,
                FlushExpired,
            }

            let action = {
                let mut intake = self.intake.lock();
                loop {
                    if intake.cancelled {
                        let drained = intake.queue.len() as i64;
                        intake.queue.clear();
                        if drained > 0 {
                            self.pending.fetch_sub(drained, Ordering::SeqCst);
                        }
                        break Action::Cancelled;
                    }
                    if !intake.drops.is_empty() || intake.drop_overflow > 0 {
                        let records: Vec<AlertRecord> = intake.drops.drain(..).collect();
                        let overflow = intake.drop_overflow;
                        intake.drop_overflow = 0;
                        break Action::Drops(records, overflow);
                    }
                    if !intake.queue.is_empty() {
                        let mut items = Vec::with_capacity(intake.queue.len().min(MAX_BATCH_ITEMS));
                        while items.len() < MAX_BATCH_ITEMS {
                            match intake.queue.pop_front() {
                                Some(item) => items.push(item),
                                None => break,
                            }
                        }
                        break Action::Items(items);
                    }
                    if intake.queue_closed {
                        break Action::DrainAndExit;
                    }

                    let next_deadline = batches.values().map(|p| p.until).min();
                    if let Some(deadline) = next_deadline {
                        if Instant::now() >= deadline {
                            break Action::FlushExpired;
                        }
                        self.intake_cv.wait_until(&mut intake, deadline);
                    } else {
                        self.intake_cv.wait(&mut intake);
                    }
                }
            };

            match action {
                Action::Cancelled => {
                    for (_, batch) in batches.drain() {
                        self.pending
                            .fetch_sub(batch.items.len() as i64, Ordering::SeqCst);
                    }
                    self.close_work();
                    return;
                }
                Action::Drops(records, overflow) => {
                    if overflow > 0 {
                        crate::log_warn!(
                            "alert drop observations discarded under overload",
                            "count" => overflow,
                        );
                    }
                    self.report_all(records);
                }
                Action::Items(items) => {
                    self.report_all(status_records(&items, "queued", 0, ""));
                    for item in items {
                        add(&mut batches, item);
                    }
                }
                Action::FlushExpired => {
                    let now = Instant::now();
                    let expired_keys: Vec<String> = batches
                        .iter()
                        .filter_map(|(k, p)| (now >= p.until).then(|| k.clone()))
                        .collect();
                    for key in expired_keys {
                        flush(&mut batches, &key);
                    }
                }
                Action::DrainAndExit => {
                    let mut keys: Vec<String> = batches.keys().cloned().collect();
                    keys.sort();
                    for key in keys {
                        flush(&mut batches, &key);
                    }
                    self.flush_drops();
                    self.close_work();
                    return;
                }
            }
        }
    }

    fn sleep_or_cancelled(&self, dur: Duration) -> bool {
        let mut w = self.work.lock();
        if w.cancelled {
            return true;
        }
        let deadline = Instant::now() + dur;
        while !w.cancelled {
            if self.cancel_cv.wait_until(&mut w, deadline).timed_out() {
                break;
            }
        }
        w.cancelled
    }

    fn worker_loop(self: &Arc<Self>) {
        loop {
            let batch = {
                let mut w = self.work.lock();
                loop {
                    if w.cancelled {
                        while let Some(dropped) = w.queue.pop_front() {
                            self.pending
                                .fetch_sub(dropped.len() as i64, Ordering::SeqCst);
                        }
                        self.work_space_cv.notify_all();
                        return;
                    }
                    if let Some(batch) = w.queue.pop_front() {
                        w.busy_workers += 1;
                        self.work_space_cv.notify_one();
                        break batch;
                    }
                    if w.closed {
                        return;
                    }
                    self.work_ready_cv.wait(&mut w);
                }
            };
            let _busy_guard = BusyWorkerGuard(self);
            self.process_batch(batch);
        }
    }

    fn process_batch(&self, batch: Vec<Delivery>) {
        let batch_len = batch.len() as i64;
        if self.is_cancelled() {
            self.pending.fetch_sub(batch_len, Ordering::SeqCst);
            return;
        }

        let alert = Alert {
            run: Run::default(),
            runs: batch.iter().map(|item| item.alert.run.clone()).collect(),
        };

        let mut last_err: Option<String> = None;
        let mut last_panic: Option<fault::PanicError> = None;
        let mut attempts: i64 = 0;

        for attempt in 0..SEND_ATTEMPTS {
            if self.is_cancelled() {
                last_err = Some("context canceled".to_string());
                break;
            }
            attempts = (attempt + 1) as i64;
            self.report_all(status_records(&batch, "sending", attempts, ""));
            if self.is_cancelled() {
                last_err = Some("context canceled".to_string());
                break;
            }
            let channel = Arc::clone(&batch[0].channel);
            match fault::call(|| channel.send(&alert)) {
                Ok(Ok(())) => {
                    last_err = None;
                    last_panic = None;
                    break;
                }
                Ok(Err(err)) => {
                    last_err = Some(err);
                    if self.is_cancelled() {
                        break;
                    }
                }
                Err(panic_err) => {
                    last_err = Some(panic_err.to_string());
                    last_panic = Some(panic_err);
                    break;
                }
            }
            if attempt + 1 < SEND_ATTEMPTS && self.sleep_or_cancelled(Duration::from_secs(1u64 << attempt)) {
                break;
            }
        }

        let (status, reason) = match &last_err {
            None => ("sent", String::new()),
            Some(err) => {
                if !self.is_cancelled() {
                    if let Some(ref panic_err) = last_panic {
                        crate::log_error!(
                            "sending alert failed",
                            "channel" => &batch[0].name,
                            "runs" => batch.len(),
                            "attempts" => attempts,
                            "error" => err,
                            "stack" => &panic_err.stack,
                        );
                    } else {
                        crate::log_error!(
                            "sending alert failed",
                            "channel" => &batch[0].name,
                            "runs" => batch.len(),
                            "attempts" => attempts,
                            "error" => err,
                        );
                    }
                }
                ("failed", err.clone())
            }
        };

        self.report_all(status_records(&batch, status, attempts, &reason));
        self.pending.fetch_sub(batch_len, Ordering::SeqCst);
    }
}

fn push_drop(intake: &mut IntakeState, rec: AlertRecord) {
    if intake.drops.len() >= MAX_DROP_OBSERVATIONS {
        intake.drops.pop_front();
        intake.drop_overflow += 1;
    }
    intake.drops.push_back(rec);
}

/// Checks whether two channel handles refer to the exact same channel instance
/// so a credential reload flushes prior batches cleanly without mixing credentials.
/// Channels returning `identity() == 0` are treated as non-comparable and kept separate.
fn same_channel(a: &Arc<dyn Channel>, b: &Arc<dyn Channel>) -> bool {
    let a_id = a.identity();
    let b_id = b.identity();
    if a_id == 0 || b_id == 0 {
        return false;
    }
    a_id == b_id && std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

/// Returns the delivery record channel key for a run. Worker exhaustion uses a
/// distinct suffix to preserve the last run's failure alert record.
pub fn delivery_record_name(name: &str, run: &Run) -> String {
    if run.status == "exhausted" {
        format!("{name}~worker_exhausted")
    } else {
        name.to_string()
    }
}

fn status_records(
    batch: &[Delivery],
    status: &str,
    attempts: i64,
    reason: &str,
) -> Vec<AlertRecord> {
    batch
        .iter()
        .map(|item| AlertRecord {
            run_id: item.alert.run.id.clone(),
            channel: delivery_record_name(&item.name, &item.alert.run),
            status: status.to_string(),
            attempts,
            reason: reason.to_string(),
        })
        .collect()
}

/// Formats an alert (single run or batched runs) for outbound delivery.
pub fn format_alert(alert: &Alert) -> String {
    if alert.runs.is_empty() {
        return format_telegram(&alert.run);
    }
    let mut out = String::from("minicrond alerts\n");
    for (i, run) in alert.runs.iter().enumerate() {
        if i > 0 {
            out.push_str("\n\n");
        }
        let formatted = format_telegram(run);
        out.push_str(
            formatted
                .strip_prefix("minicrond alert\n")
                .unwrap_or(&formatted),
        );
    }
    out
}

/// Formats a single run alert for Telegram.
pub fn format_telegram(run: &Run) -> String {
    let mut out = format!(
        "minicrond alert\nDefinition: {}\nStatus: {}\nRun: {}",
        run.job, run.status, run.id
    );
    if !run.end_reason.is_empty() {
        let _ = write!(out, "\nReason: {}", run.end_reason);
    }
    if let Some(code) = run.exit_code {
        let _ = write!(out, "\nExit code: {code}");
    }
    if let (Some(started), Some(ended)) = (run.started_at, run.ended_at) {
        let _ = write!(
            out,
            "\nDuration: {}",
            format_go_duration_ms(ended.signed_duration_since(started))
        );
    }
    out
}

/// Formats a duration rounded to the nearest millisecond, matching Go's
/// `time.Duration.Round(time.Millisecond).String()`.
fn format_go_duration_ms(delta: chrono::Duration) -> String {
    let total_ms: i128 = match delta.num_nanoseconds() {
        Some(ns) => {
            let ns = ns as i128;
            let half = 500_000i128;
            if ns >= 0 {
                (ns + half) / 1_000_000
            } else {
                -(((-ns) + half) / 1_000_000)
            }
        }
        None => delta.num_milliseconds() as i128,
    };

    if total_ms == 0 {
        return "0s".to_string();
    }

    let neg = total_ms < 0;
    let abs_ms = total_ms.unsigned_abs();
    if abs_ms < 1000 {
        return if neg {
            format!("-{abs_ms}ms")
        } else {
            format!("{abs_ms}ms")
        };
    }

    let total_secs = abs_ms / 1000;
    let ms = abs_ms % 1000;
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    if hours > 0 {
        let _ = write!(out, "{hours}h{mins}m");
    } else if mins > 0 {
        let _ = write!(out, "{mins}m");
    }
    let _ = write!(out, "{secs}");
    if ms > 0 {
        let frac = format!("{ms:03}");
        out.push('.');
        out.push_str(frac.trim_end_matches('0'));
    }
    out.push('s');
    out
}

/// Encodes a form field value using `application/x-www-form-urlencoded`
/// matching Go's `url.QueryEscape` (`+` for space, uppercase `%XX` hex).
fn form_urlencode(s: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            b' ' => out.push('+'),
            _ => {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    struct CaptureChannel {
        tx: mpsc::Sender<Alert>,
    }

    impl CaptureChannel {
        fn new() -> (Arc<Self>, mpsc::Receiver<Alert>) {
            let (tx, rx) = mpsc::channel();
            (Arc::new(Self { tx }), rx)
        }
    }

    impl Channel for CaptureChannel {
        fn send(&self, alert: &Alert) -> Result<(), String> {
            self.tx
                .send(alert.clone())
                .map_err(|_| "receiver dropped".to_string())
        }

        fn identity(&self) -> usize {
            self as *const Self as usize
        }
    }

    struct NonComparableChannel {
        tx: mpsc::Sender<Alert>,
    }

    impl Channel for NonComparableChannel {
        fn send(&self, alert: &Alert) -> Result<(), String> {
            self.tx
                .send(alert.clone())
                .map_err(|_| "receiver dropped".to_string())
        }

        fn identity(&self) -> usize {
            0
        }
    }

    struct PanicChannel {
        calls: AtomicUsize,
    }

    impl Channel for PanicChannel {
        fn send(&self, _alert: &Alert) -> Result<(), String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            panic!("transport failed");
        }

        fn identity(&self) -> usize {
            self as *const Self as usize
        }
    }

    struct FlakyChannel {
        fail_times: usize,
        calls: AtomicUsize,
        tx: mpsc::Sender<Alert>,
    }

    impl Channel for FlakyChannel {
        fn send(&self, alert: &Alert) -> Result<(), String> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n <= self.fail_times {
                return Err(format!("transient failure {n}"));
            }
            let _ = self.tx.send(alert.clone());
            Ok(())
        }

        fn identity(&self) -> usize {
            self as *const Self as usize
        }
    }

    fn ops_channel(batch_window: i64) -> AlertChannel {
        AlertChannel {
            name: "ops".to_string(),
            channel_type: "telegram".to_string(),
            bot_token: "123:test".to_string(),
            chat_id: "123".to_string(),
            batch_window,
            ..AlertChannel::default()
        }
    }

    fn def_with_alerts(name: &str, alerts: &[&str]) -> Definition {
        Definition {
            name: name.to_string(),
            alerts: Some(alerts.iter().map(|s| (*s).to_string()).collect()),
            ..Definition::default()
        }
    }

    fn replace_channel(d: &Dispatcher, name: &str, channel: Arc<dyn Channel>) {
        let mut reg = d.inner.registry.write();
        reg.channels.insert(name.to_string(), channel);
    }

    /// Minimal single-request HTTP/1.1 mock server on `127.0.0.1:0`.
    struct MockHttpRequest {
        method: String,
        path: String,
        content_type: String,
        body: String,
    }

    fn spawn_mock_http_server(
        status_line: &'static str,
        response_body: &'static str,
    ) -> (
        String,
        mpsc::Receiver<MockHttpRequest>,
        JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            let _ = reader.read_line(&mut request_line);
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("").to_string();
            let path = parts.next().unwrap_or("").to_string();
            let mut content_len = 0usize;
            let mut content_type = String::new();
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    break;
                }
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    break;
                }
                if let Some((k, v)) = trimmed.split_once(':') {
                    if k.eq_ignore_ascii_case("content-length") {
                        content_len = v.trim().parse().unwrap_or(0);
                    } else if k.eq_ignore_ascii_case("content-type") {
                        content_type = v.trim().to_string();
                    }
                }
            }
            let mut body_buf = vec![0u8; content_len];
            if content_len > 0 {
                let _ = reader.read_exact(&mut body_buf);
            }
            let _ = tx.send(MockHttpRequest {
                method,
                path,
                content_type,
                body: String::from_utf8_lossy(&body_buf).into_owned(),
            });
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        });
        (format!("http://{addr}"), rx, handle)
    }

    #[test]
    fn test_zero_idle_threads_when_unused() {
        let d = Dispatcher::new(&[ops_channel(10)], None).unwrap();
        assert_eq!(d.inner.lifecycle.lock().handles.len(), 0);
        assert_eq!(d.inner.lifecycle.lock().active_threads, 0);

        // Non-matching status or empty alerts must NOT spawn any threads.
        d.notify(
            &Run {
                id: "r1".into(),
                status: "succeeded".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );
        d.notify(
            &Run {
                id: "r2".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &Definition::default(),
        );
        d.reload(&[ops_channel(20)]).unwrap();
        assert_eq!(d.inner.lifecycle.lock().handles.len(), 0);
        assert_eq!(d.queue_depth(), 0);

        d.close(Duration::from_secs(1)).unwrap();
        assert_eq!(d.inner.lifecycle.lock().handles.len(), 0);
    }

    #[test]
    fn test_batch_flushes_on_close() {
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);
        let def = def_with_alerts("job", &["ops"]);

        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        d.notify(
            &Run {
                id: "two".into(),
                status: "timeout".into(),
                ..Run::default()
            },
            &def,
        );

        d.close(Duration::from_secs(5)).unwrap();
        let got = rx.try_recv().expect("batch was not sent");
        assert_eq!(got.runs.len(), 2);
        assert_eq!(got.runs[0].id, "one");
        assert_eq!(got.runs[1].id, "two");
        assert!(rx.try_recv().is_err(), "expected one message");
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_batch_window_sends_without_close() {
        let d = Dispatcher::new(&[ops_channel(1)], None).unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);

        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );

        let got = rx
            .recv_timeout(Duration::from_secs(3))
            .expect("batch window did not flush");
        assert_eq!(got.runs.len(), 1);
        assert_eq!(got.runs[0].id, "one");
        d.close(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn test_batch_reload_flushes_previous_channel_without_mixing_credentials() {
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let (old_ch, old_rx) = CaptureChannel::new();
        let (new_ch, new_rx) = CaptureChannel::new();
        replace_channel(&d, "ops", old_ch);
        let def = def_with_alerts("job", &["ops"]);

        d.notify(
            &Run {
                id: "before".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        replace_channel(&d, "ops", new_ch);
        d.notify(
            &Run {
                id: "after".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );

        d.close(Duration::from_secs(5)).unwrap();
        let old_got = old_rx.try_recv().expect("old channel received no batch");
        let new_got = new_rx.try_recv().expect("new channel received no batch");
        assert_eq!(old_got.runs.len(), 1);
        assert_eq!(old_got.runs[0].id, "before");
        assert_eq!(new_got.runs.len(), 1);
        assert_eq!(new_got.runs[0].id, "after");
    }

    #[test]
    fn test_batch_splits_at_3500_bytes() {
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);
        let def = def_with_alerts("job", &["ops"]);

        // Each formatted run is ~600 bytes -> 10 runs (~6000 bytes) must split into multiple messages,
        // each <= 3500 bytes when formatted.
        let long_reason = "x".repeat(520);
        for i in 0..10 {
            d.notify(
                &Run {
                    id: format!("run-{i:02}"),
                    job: "nightly-backup".into(),
                    status: "failed".into(),
                    end_reason: long_reason.clone(),
                    ..Run::default()
                },
                &def,
            );
        }
        d.close(Duration::from_secs(5)).unwrap();

        let mut batches = Vec::new();
        while let Ok(alert) = rx.try_recv() {
            batches.push(alert);
        }
        assert!(
            batches.len() >= 2,
            "expected split into multiple batches, got {}",
            batches.len()
        );
        let mut total_runs = 0;
        for alert in &batches {
            let formatted = format_alert(alert);
            assert!(
                formatted.len() <= MAX_TELEGRAM_BATCH_BYTES,
                "batch exceeded 3500 bytes: {}",
                formatted.len()
            );
            total_runs += alert.runs.len();
        }
        assert_eq!(total_runs, 10);
    }

    #[test]
    fn test_format_alert_and_duration_rounding() {
        let started = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let ended = started + chrono::Duration::milliseconds(1500);
        let run = Run {
            id: "run-1".into(),
            job: "backup".into(),
            status: "failed".into(),
            end_reason: "exit_code".into(),
            exit_code: Some(7),
            started_at: Some(started),
            ended_at: Some(ended),
            ..Run::default()
        };
        let single = format_alert(&Alert {
            run: run.clone(),
            runs: Vec::new(),
        });
        assert_eq!(
            single,
            "minicrond alert\nDefinition: backup\nStatus: failed\nRun: run-1\nReason: exit_code\nExit code: 7\nDuration: 1.5s"
        );

        let batch = format_alert(&Alert {
            run: Run::default(),
            runs: vec![
                Run {
                    id: "one".into(),
                    job: "backup".into(),
                    status: "failed".into(),
                    ..Run::default()
                },
                Run {
                    id: "two".into(),
                    job: "worker".into(),
                    status: "timeout".into(),
                    ..Run::default()
                },
            ],
        });
        assert!(batch.starts_with("minicrond alerts\n"));
        assert!(batch.contains("Run: one\n\nDefinition: worker"));
        assert!(batch.contains("Status: timeout"));

        assert_eq!(format_go_duration_ms(chrono::Duration::zero()), "0s");
        assert_eq!(
            format_go_duration_ms(chrono::Duration::nanoseconds(499_999)),
            "0s"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::nanoseconds(500_000)),
            "1ms"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(500)),
            "500ms"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(1000)),
            "1s"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(1050)),
            "1.05s"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(60_000)),
            "1m0s"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(3_661_200)),
            "1h1m1.2s"
        );
        assert_eq!(
            format_go_duration_ms(chrono::Duration::milliseconds(-1500)),
            "-1.5s"
        );
    }

    #[test]
    fn test_telegram_send_http_post_and_body_format() {
        let (base_url, rx, server) = spawn_mock_http_server("200 OK", r#"{"ok":true}"#);

        let started = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let ended = started + chrono::Duration::milliseconds(1500);
        let channel =
            TelegramChannel::with_api_base("test-token".into(), "-100123".into(), true, base_url);
        channel
            .send(&Alert {
                run: Run {
                    id: "run-1".into(),
                    job: "backup".into(),
                    status: "failed".into(),
                    end_reason: "exit_code".into(),
                    exit_code: Some(7),
                    started_at: Some(started),
                    ended_at: Some(ended),
                    ..Run::default()
                },
                runs: Vec::new(),
            })
            .expect("telegram send failed");

        let req = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let _ = server.join();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/bottest-token/sendMessage");
        assert_eq!(req.content_type, "application/x-www-form-urlencoded");
        for want in [
            "chat_id=-100123",
            "disable_notification=true",
            "Definition%3A+backup",
            "Exit+code%3A+7",
            "Duration%3A+1.5s",
        ] {
            assert!(
                req.body.contains(want),
                "request body {:?} does not contain {:?}",
                req.body,
                want
            );
        }
    }

    #[test]
    fn test_telegram_accepts_empty_200_and_rejects_ok_false() {
        let (base_url, _rx, server) = spawn_mock_http_server("200 OK", "");
        let channel =
            TelegramChannel::with_api_base("123:secret".into(), "1".into(), false, base_url);
        channel
            .send(&Alert {
                run: Run {
                    id: "r1".into(),
                    job: "j".into(),
                    status: "failed".into(),
                    ..Run::default()
                },
                runs: Vec::new(),
            })
            .expect("empty 200 should succeed");
        let _ = server.join();

        let (base_url2, _rx2, server2) =
            spawn_mock_http_server("200 OK", r#"{"ok":false,"description":"bad"}"#);
        let channel2 =
            TelegramChannel::with_api_base("123:secret".into(), "1".into(), false, base_url2);
        let err = channel2
            .send(&Alert {
                run: Run {
                    id: "r1".into(),
                    job: "j".into(),
                    status: "failed".into(),
                    ..Run::default()
                },
                runs: Vec::new(),
            })
            .unwrap_err();
        let _ = server2.join();
        assert_eq!(err, "Telegram API rejected the alert");
    }

    #[test]
    fn test_telegram_does_not_expose_token_on_http_or_transport_error() {
        let (base_url, _rx, server) = spawn_mock_http_server("401 Unauthorized", "unauthorized");
        let channel = TelegramChannel::with_api_base(
            "secret-token".into(),
            "123".into(),
            false,
            base_url.clone(),
        );
        let err = channel
            .send(&Alert {
                run: Run {
                    id: "run-1".into(),
                    job: "job".into(),
                    status: "failed".into(),
                    ..Run::default()
                },
                runs: Vec::new(),
            })
            .unwrap_err();
        let _ = server.join();
        assert_eq!(err, "Telegram API returned 401 Unauthorized");
        assert!(!err.contains("secret-token"));

        // Server is now closed -> transport error must also hide token.
        let err2 = channel
            .send(&Alert {
                run: Run {
                    id: "run-1".into(),
                    job: "job".into(),
                    status: "failed".into(),
                    ..Run::default()
                },
                runs: Vec::new(),
            })
            .unwrap_err();
        assert_eq!(err2, "Telegram request failed");
        assert!(!err2.contains("secret-token"));

        // Debug representation must also redact token.
        let dbg = format!("{channel:?}");
        assert!(!dbg.contains("secret-token"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[test]
    fn test_notify_on_filters_statuses_per_channel() {
        let configs = vec![
            AlertChannel {
                name: "failures".into(),
                channel_type: "telegram".into(),
                bot_token: "123:token".into(),
                chat_id: "1".into(),
                ..AlertChannel::default()
            },
            AlertChannel {
                name: "backups".into(),
                channel_type: "telegram".into(),
                bot_token: "123:token".into(),
                chat_id: "2".into(),
                notify_on: vec!["skipped".into(), "succeeded".into()],
                ..AlertChannel::default()
            },
        ];
        let mut registry = prepare(&configs).unwrap();
        let (failures_ch, failures_rx) = CaptureChannel::new();
        let (backups_ch, backups_rx) = CaptureChannel::new();
        registry.channels.insert("failures".into(), failures_ch);
        registry.channels.insert("backups".into(), backups_ch);
        registry
            .windows
            .insert("failures".into(), Duration::from_secs(3600));
        registry
            .windows
            .insert("backups".into(), Duration::from_secs(3600));

        let d = Dispatcher::new(&[], None).unwrap();
        d.apply(registry).unwrap();

        let both = def_with_alerts("job", &["failures", "backups"]);
        for status in [
            "succeeded",
            "failed",
            "timeout",
            "skipped",
            "missed",
            "stopped",
        ] {
            d.notify(
                &Run {
                    id: status.into(),
                    status: status.into(),
                    ..Run::default()
                },
                &both,
            );
        }
        d.close(Duration::from_secs(5)).unwrap();

        let collect_ids = |rx: mpsc::Receiver<Alert>| -> Vec<String> {
            let mut out = Vec::new();
            while let Ok(alert) = rx.try_recv() {
                for r in alert.runs {
                    out.push(r.id);
                }
            }
            out.sort();
            out
        };
        assert_eq!(collect_ids(failures_rx), vec!["failed", "timeout"]);
        assert_eq!(collect_ids(backups_rx), vec!["skipped", "succeeded"]);
    }

    #[test]
    fn test_prepare_uses_literal_credentials_and_rejects_duplicates() {
        let mut c = AlertChannel {
            name: "ops".into(),
            channel_type: "telegram".into(),
            bot_token: "123:stored_token".into(),
            chat_id: "-123".into(),
            ..AlertChannel::default()
        };
        let registry = prepare(std::slice::from_ref(&c)).unwrap();
        assert_eq!(registry.windows["ops"], Duration::from_secs(10));

        let dup_err = prepare(&[c.clone(), c.clone()]).err().unwrap();
        assert!(dup_err.contains("duplicate alert channel"));

        for bad_token in ["env:PRIVATE_TOKEN", "file:/tmp/PRIVATE_TOKEN"] {
            c.bot_token = bad_token.into();
            let err = prepare(std::slice::from_ref(&c)).err().unwrap();
            assert!(
                !err.contains(bad_token),
                "error leaked secret reference: {err}"
            );
        }
    }

    #[test]
    fn test_delete_registry_keeps_queued_deliveries() {
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let (old_ch, old_rx) = CaptureChannel::new();
        let mut reg = prepare(&[ops_channel(3600)]).unwrap();
        reg.channels.insert("ops".into(), old_ch);
        d.apply(reg).unwrap();

        let def = def_with_alerts("job", &["ops"]);
        d.notify(
            &Run {
                id: "before-delete".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );

        let empty = prepare(&[]).unwrap();
        d.apply(empty).unwrap();

        d.notify(
            &Run {
                id: "after-delete".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        d.close(Duration::from_secs(5)).unwrap();

        let got = old_rx.try_recv().expect("delete cancelled queued alert");
        assert_eq!(got.runs.len(), 1);
        assert_eq!(got.runs[0].id, "before-delete");
        assert!(old_rx.try_recv().is_err());
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_exhaustion_event_uses_bounded_batch_pipeline_and_record_key() {
        let recorded = Arc::new(Mutex::new(Vec::<AlertRecord>::new()));
        let recorded_clone = Arc::clone(&recorded);
        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(move |recs| {
                recorded_clone.lock().extend(recs);
                Ok(())
            })),
        )
        .unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);

        let def = def_with_alerts("queue", &["ops"]);
        for id in ["last-run", ""] {
            d.notify_exhausted(
                &def,
                &WorkerExhaustion {
                    reason: "restart attempts exhausted after 5 failures".into(),
                    last_run_id: id.into(),
                    attempts: 5,
                    revision: 1,
                    at: Utc::now(),
                },
            );
        }
        d.close(Duration::from_secs(5)).unwrap();

        let alert = rx.try_recv().expect("no exhaustion alert");
        assert_eq!(alert.runs.len(), 2);
        assert_eq!(alert.runs[0].status, "exhausted");
        assert_eq!(alert.runs[0].kind, KIND_WORKER);
        assert!(format_alert(&alert).contains("restart attempts exhausted"));
        assert_eq!(
            delivery_record_name("ops", &alert.runs[0]),
            "ops~worker_exhausted"
        );

        // Empty run_id must NOT be persisted to the record callback; "last-run" must use
        // the `ops~worker_exhausted` channel key.
        let recs = recorded.lock();
        assert!(!recs.is_empty());
        assert!(recs.iter().all(|r| r.run_id == "last-run"));
        assert!(recs.iter().all(|r| r.channel == "ops~worker_exhausted"));
        assert!(recs.iter().any(|r| r.status == "sent"));
    }

    #[test]
    fn test_notify_overload_does_not_wait_for_drop_recording() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();
        let dropped_state = Arc::new(Mutex::new((0usize, Vec::<String>::new())));

        let gate_cb = Arc::clone(&gate);
        let dropped_cb = Arc::clone(&dropped_state);
        let record_fn: RecordFunc = Arc::new(move |records| {
            let _ = started_tx.send(());
            {
                let mut open = gate_cb.0.lock();
                while !*open {
                    gate_cb.1.wait(&mut open);
                }
            }
            let mut st = dropped_cb.lock();
            for r in records {
                if r.status == "dropped" {
                    st.0 += 1;
                    st.1.push(r.run_id);
                }
            }
            Ok(())
        });

        let channels = vec![ops_channel(3600)];
        let d = Dispatcher::new(&channels, Some(record_fn)).unwrap();
        let (capture, _rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);

        d.notify(
            &Run {
                id: "first".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("record callback never started");

        // Fire 600 failures while the batcher is blocked in record_fn.
        let def = def_with_alerts("job", &["ops", "missing"]);
        let start = Instant::now();
        for i in 0..600 {
            d.notify(
                &Run {
                    id: format!("run-{i}"),
                    status: "failed".into(),
                    ..Run::default()
                },
                &def,
            );
        }
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "notify blocked on drop recording"
        );

        // Registry replacement must stay prompt too.
        let reg_start = Instant::now();
        let registry = prepare(&channels).unwrap();
        d.apply(registry).unwrap();
        assert!(reg_start.elapsed() < Duration::from_secs(1));

        {
            let intake = d.inner.intake.lock();
            assert_eq!(intake.drops.len(), MAX_DROP_OBSERVATIONS);
            assert!(intake.drop_overflow > 0);
        }

        // Unblock record callback and verify newest 256 drops are recorded in oldest-first order.
        {
            let mut open = gate.0.lock();
            *open = true;
            gate.1.notify_all();
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let (count, has_newest) = {
                let st = dropped_state.lock();
                (st.0, st.1.iter().any(|id| id == "run-599"))
            };
            if count >= MAX_DROP_OBSERVATIONS {
                assert_eq!(count, MAX_DROP_OBSERVATIONS);
                assert!(has_newest, "newest drop must be preserved");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for drop observations, got {count}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        d.close(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn test_transport_panic_marks_delivery_failed_without_retry() {
        let channel = Arc::new(PanicChannel {
            calls: AtomicUsize::new(0),
        });
        let failed = Arc::new(AtomicBool::new(false));
        let failed_cb = Arc::clone(&failed);
        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(move |records| {
                for r in records {
                    if r.status == "failed" && r.attempts == 1 {
                        failed_cb.store(true, Ordering::SeqCst);
                    }
                }
                Ok(())
            })),
        )
        .unwrap();
        replace_channel(&d, "ops", Arc::clone(&channel) as Arc<dyn Channel>);

        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );
        d.close(Duration::from_secs(5)).unwrap();

        assert!(failed.load(Ordering::SeqCst));
        assert_eq!(channel.calls.load(Ordering::SeqCst), 1);
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_test_channel_handles_panic_and_unknown_and_closed() {
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let err = d.test_channel("missing").unwrap_err();
        assert!(err.contains("unknown alert channel"));

        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);
        d.test_channel("ops").unwrap();
        let got = rx.try_recv().unwrap();
        assert_eq!(got.run.id, "test");
        assert_eq!(got.run.job, "test");
        assert_eq!(got.run.status, "test");

        replace_channel(
            &d,
            "ops",
            Arc::new(PanicChannel {
                calls: AtomicUsize::new(0),
            }),
        );
        let panic_err = d.test_channel("ops").unwrap_err();
        assert!(panic_err.contains("panic: transport failed"));

        d.close(Duration::from_secs(5)).unwrap();
        let closed_err = d.test_channel("ops").unwrap_err();
        assert_eq!(closed_err, "alert dispatcher is closed");
    }

    #[test]
    fn test_record_panic_does_not_stop_delivery() {
        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(|_| panic!("record failed"))),
        )
        .unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);

        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );
        d.close(Duration::from_secs(5)).unwrap();
        assert!(rx.try_recv().is_ok());
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_non_comparable_channels_stay_separate() {
        let (tx, rx) = mpsc::channel();
        let ch: Arc<dyn Channel> = Arc::new(NonComparableChannel { tx });
        assert!(!same_channel(&ch, &ch));

        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        replace_channel(&d, "ops", ch);
        let def = def_with_alerts("job", &["ops"]);
        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        d.notify(
            &Run {
                id: "two".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        d.close(Duration::from_secs(5)).unwrap();
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_retry_succeeds_on_second_attempt() {
        let (tx, rx) = mpsc::channel();
        let ch = Arc::new(FlakyChannel {
            fail_times: 1,
            calls: AtomicUsize::new(0),
            tx,
        });
        let statuses = Arc::new(Mutex::new(Vec::<(String, i64)>::new()));
        let statuses_cb = Arc::clone(&statuses);
        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(move |records| {
                let mut s = statuses_cb.lock();
                for r in records {
                    s.push((r.status, r.attempts));
                }
                Ok(())
            })),
        )
        .unwrap();
        replace_channel(&d, "ops", Arc::clone(&ch) as Arc<dyn Channel>);

        d.notify(
            &Run {
                id: "flaky-1".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );
        d.close(Duration::from_secs(5)).unwrap();

        assert_eq!(ch.calls.load(Ordering::SeqCst), 2);
        assert!(rx.try_recv().is_ok());
        let recorded = statuses.lock().clone();
        assert_eq!(
            recorded,
            vec![
                ("queued".into(), 0),
                ("sending".into(), 1),
                ("sending".into(), 2),
                ("sent".into(), 2),
            ]
        );
    }

    #[test]
    fn test_notify_burst_coalesced_in_one_queued_record_call() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (groups_tx, groups_rx) = mpsc::channel();
        let gate_cb = Arc::clone(&gate);
        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(move |records| {
                if records[0].status == "queued" {
                    let _ = groups_tx.send(records.len());
                    let mut open = gate_cb.0.lock();
                    while !*open {
                        gate_cb.1.wait(&mut open);
                    }
                }
                Ok(())
            })),
        )
        .unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);
        let def = def_with_alerts("job", &["ops"]);

        d.notify(
            &Run {
                id: "first".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );
        assert_eq!(groups_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 1);

        for i in 0..10 {
            d.notify(
                &Run {
                    id: i.to_string(),
                    status: "failed".into(),
                    ..Run::default()
                },
                &def,
            );
        }
        {
            let mut open = gate.0.lock();
            *open = true;
            gate.1.notify_all();
        }
        assert_eq!(groups_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 10);

        d.close(Duration::from_secs(5)).unwrap();
        let alert = rx.try_recv().unwrap();
        assert_eq!(alert.runs.len(), 11);
    }

    #[test]
    fn test_close_timeout_cancels_remaining_work() {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();
        let gate_cb = Arc::clone(&gate);

        let d = Dispatcher::new(
            &[ops_channel(3600)],
            Some(Arc::new(move |records| {
                if records[0].status == "sending" {
                    let _ = started_tx.send(());
                    let mut open = gate_cb.0.lock();
                    while !*open {
                        gate_cb.1.wait(&mut open);
                    }
                }
                Ok(())
            })),
        )
        .unwrap();
        let (capture, rx) = CaptureChannel::new();
        replace_channel(&d, "ops", capture);

        d.notify(
            &Run {
                id: "one".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );

        let d_close = Arc::clone(&d);
        let close_handle = std::thread::spawn(move || d_close.close(Duration::from_millis(100)));

        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("sending record did not start");

        let first_close = close_handle.join().unwrap();
        assert!(first_close.is_err(), "expected close timeout error");

        // Unblock the callback; because dispatcher is cancelled, delivery must NOT begin.
        {
            let mut open = gate.0.lock();
            *open = true;
            gate.1.notify_all();
        }
        d.close(Duration::from_secs(2)).unwrap();
        assert_eq!(d.queue_depth(), 0);
        assert!(
            rx.try_recv().is_err(),
            "delivery began after shutdown cancellation"
        );
    }

    #[test]
    fn test_drop_only_spawns_no_sender_workers_and_sender_pool_caps_at_4() {
        // Drop-only workload spawns only the batcher (0 sender workers).
        let recorded = Arc::new(Mutex::new(Vec::<AlertRecord>::new()));
        let recorded_cb = Arc::clone(&recorded);
        let d_drop = Dispatcher::new(
            &[],
            Some(Arc::new(move |recs| {
                recorded_cb.lock().extend(recs);
                Ok(())
            })),
        )
        .unwrap();
        d_drop.notify(
            &Run {
                id: "missing-run".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["missing"]),
        );
        d_drop.close(Duration::from_secs(5)).unwrap();
        assert_eq!(d_drop.inner.work.lock().workers_spawned, 0);
        assert_eq!(recorded.lock().len(), 1);
        assert_eq!(recorded.lock()[0].reason, "alert channel is unavailable");

        // Concurrent slow sends across 6 channels must cap sender workers at 4.
        struct BlockingChannel {
            gate: Arc<(Mutex<bool>, Condvar)>,
            started: mpsc::Sender<()>,
        }
        impl Channel for BlockingChannel {
            fn send(&self, _alert: &Alert) -> Result<(), String> {
                let _ = self.started.send(());
                let mut open = self.gate.0.lock();
                while !*open {
                    self.gate.1.wait(&mut open);
                }
                Ok(())
            }
            fn identity(&self) -> usize {
                self as *const Self as usize
            }
        }

        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let (started_tx, started_rx) = mpsc::channel();
        let configs: Vec<AlertChannel> = (0..6)
            .map(|i| AlertChannel {
                name: format!("ch{i}"),
                channel_type: "telegram".into(),
                bot_token: "123:test".into(),
                chat_id: "123".into(),
                batch_window: 3600,
                ..AlertChannel::default()
            })
            .collect();
        let d = Dispatcher::new(&configs, None).unwrap();
        let names: Vec<String> = (0..6).map(|i| format!("ch{i}")).collect();
        for name in &names {
            replace_channel(
                &d,
                name,
                Arc::new(BlockingChannel {
                    gate: Arc::clone(&gate),
                    started: started_tx.clone(),
                }),
            );
        }
        let def = Definition {
            name: "job".into(),
            alerts: Some(names),
            ..Definition::default()
        };
        d.notify(
            &Run {
                id: "burst".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def,
        );

        let d_close = Arc::clone(&d);
        let close_thread = std::thread::spawn(move || d_close.close(Duration::from_secs(5)));

        // Exactly 4 workers can run concurrently.
        for _ in 0..SENDER_WORKERS {
            started_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("worker did not start");
        }
        assert_eq!(d.inner.work.lock().workers_spawned, SENDER_WORKERS);

        {
            let mut open = gate.0.lock();
            *open = true;
            gate.1.notify_all();
        }
        close_thread.join().unwrap().unwrap();
        assert_eq!(d.inner.work.lock().workers_spawned, SENDER_WORKERS);
        assert_eq!(d.queue_depth(), 0);
    }

    #[test]
    fn test_retry_backoff_wakes_immediately_on_close_timeout() {
        struct AlwaysFailChannel {
            calls: AtomicUsize,
            first_failed: mpsc::Sender<()>,
        }
        impl Channel for AlwaysFailChannel {
            fn send(&self, _alert: &Alert) -> Result<(), String> {
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _ = self.first_failed.send(());
                }
                Err("network down".into())
            }
            fn identity(&self) -> usize {
                self as *const Self as usize
            }
        }

        let (tx, rx) = mpsc::channel();
        let ch = Arc::new(AlwaysFailChannel {
            calls: AtomicUsize::new(0),
            first_failed: tx,
        });
        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        replace_channel(&d, "ops", Arc::clone(&ch) as Arc<dyn Channel>);
        d.notify(
            &Run {
                id: "fail-1".into(),
                status: "failed".into(),
                ..Run::default()
            },
            &def_with_alerts("job", &["ops"]),
        );

        let d_close = Arc::clone(&d);
        let start = Instant::now();
        let handle = std::thread::spawn(move || d_close.close(Duration::from_millis(120)));
        rx.recv_timeout(Duration::from_secs(2))
            .expect("first attempt did not run");
        assert!(handle.join().unwrap().is_err());

        // Second close must return promptly because backoff sleep woke immediately on cancel.
        d.close(Duration::from_secs(2)).unwrap();
        assert!(
            start.elapsed() < Duration::from_millis(800),
            "backoff sleep did not wake promptly on cancel: {:?}",
            start.elapsed()
        );
        assert_eq!(ch.calls.load(Ordering::SeqCst), 1);
        assert_eq!(d.queue_depth(), 0);
    }

    /// A worker that waits out a retry must not take the wakeup meant for an
    /// idle one, or a healthy channel waits for the broken one.
    #[test]
    fn test_retry_backoff_does_not_delay_other_batches() {
        struct FailingChannel(mpsc::Sender<()>);
        impl Channel for FailingChannel {
            fn send(&self, _alert: &Alert) -> Result<(), String> {
                let _ = self.0.send(());
                Err("network down".into())
            }
            fn identity(&self) -> usize {
                self as *const Self as usize
            }
        }

        let d = Dispatcher::new(&[ops_channel(3600)], None).unwrap();
        let (failed_tx, failed_rx) = mpsc::channel();
        let bad: Arc<dyn Channel> = Arc::new(FailingChannel(failed_tx));
        let (good, sent) = CaptureChannel::new();
        let good: Arc<dyn Channel> = good;
        let send = |channel: &Arc<dyn Channel>| {
            d.inner.pending.fetch_add(1, Ordering::SeqCst);
            d.inner.enqueue_work(vec![Delivery {
                channel: Arc::clone(channel),
                alert: Alert {
                    run: Run::default(),
                    runs: Vec::new(),
                },
                name: "ops".into(),
                window: Duration::ZERO,
            }]);
        };

        send(&bad);
        failed_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        // The first batch starts a second worker, the next one needs it woken.
        for _ in 0..2 {
            send(&good);
            sent.recv_timeout(Duration::from_millis(500))
                .expect("delivery waited for another channel's retry");
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = d.close(Duration::from_millis(50));
    }
}
