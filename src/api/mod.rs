//! HTTP/1.1 API server supporting dual TCP (Bearer auth) and Unix domain socket
//! (`SO_PEERCRED` peer auth) listeners, embedded SPA/OpenAPI assets, expensive-read
//! admission (`ReadGate`), and all 36 REST + SSE routes.
//!
//! Ported from Go's `internal/api/` (`api.go`, `alert_channels.go`, `contract.go`,
//! `monitor.go`, `peer_linux.go`, `readlimit.go`).

pub mod assets;
pub mod handlers;
pub mod readlimit;

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net as std_unix;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::http::header::{
    AUTHORIZATION, CONTENT_TYPE, LOCATION, WWW_AUTHENTICATE,
};
use axum::http::{HeaderName, HeaderValue, Method, Request, StatusCode, Uri};
use axum::response::Response;
use axum::routing::{get, post, put};
use axum::Router;
use base64::Engine as _;
use bytes::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use parking_lot::{Mutex, RwLock};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex, Notify, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;

use crate::api::handlers::{
    collect_monitor_snapshot, error_response, plain_response, MonitorSnapshot,
};
use crate::api::readlimit::{ReadGate, METRICS_CACHE_TTL, MONITOR_TTL};
use crate::executor;
use crate::logstore::Store as LogStore;
use crate::model::{
    sha256_hex, to_go_json, AlertChannel, Definition, InvalidAlertChannelError,
};
use crate::scheduler::Scheduler;
use crate::store::{RunMetrics, Store, StoreError};
use crate::supervisor::Supervisor;
use crate::{log_error, log_warn};

/// Boxed `Send` future alias used by [`ServerHooks`].
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Request extension tagging whether a request arrived over an authenticated
/// local Unix domain socket peer (`LocalPeer(true)`) or TCP (`LocalPeer(false)`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalPeer(pub bool);

/// Request extension on state-changing requests, cancelled when the client
/// disconnects. Handlers keep running; only a wait that exists for the client's
/// sake (`trigger?wait=true`) ends early.
#[derive(Clone, Debug)]
pub(crate) struct ClientGone(pub(crate) CancellationToken);

/// Errors returned by [`ServerHooks::save_alert_channel`] and
/// [`ServerHooks::delete_alert_channel`].
#[derive(Debug, Clone, thiserror::Error)]
pub enum AlertMutationError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Limit(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Referenced(String),
    #[error("{0}")]
    ReadOnly(String),
    #[error("{0}")]
    Internal(String),
}

impl From<InvalidAlertChannelError> for AlertMutationError {
    fn from(err: InvalidAlertChannelError) -> Self {
        AlertMutationError::Invalid(err.to_string())
    }
}

impl From<StoreError> for AlertMutationError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::InvalidInput(msg) => AlertMutationError::Invalid(msg),
            StoreError::AlertChannelLimit => AlertMutationError::Limit(err.to_string()),
            StoreError::NotFound => AlertMutationError::NotFound(err.to_string()),
            StoreError::AlertChannelReferenced => AlertMutationError::Referenced(err.to_string()),
            StoreError::ReadOnly => AlertMutationError::ReadOnly(err.to_string()),
            other => AlertMutationError::Internal(other.to_string()),
        }
    }
}

/// Errors returned by [`ServerHooks::test_alert_channel`].
#[derive(Debug, Clone, thiserror::Error)]
pub enum AlertTestError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    DeliveryFailed(String),
}

/// Daemon callbacks injected into [`Server`].
#[derive(Default)]
pub struct ServerHooks {
    pub reload: Option<Arc<dyn Fn() -> BoxFuture<Result<(), String>> + Send + Sync>>,
    pub reconcile: Option<Arc<dyn Fn() -> BoxFuture<Result<(), String>> + Send + Sync>>,
    pub alert_channels: Option<Arc<dyn Fn() -> Vec<AlertChannel> + Send + Sync>>,
    pub save_alert_channel: Option<
        Arc<
            dyn Fn(AlertChannel) -> BoxFuture<Result<AlertChannel, AlertMutationError>>
                + Send
                + Sync,
        >,
    >,
    pub delete_alert_channel:
        Option<Arc<dyn Fn(String, bool) -> BoxFuture<Result<(), AlertMutationError>> + Send + Sync>>,
    pub test_alert_channel:
        Option<Arc<dyn Fn(String) -> BoxFuture<Result<(), AlertTestError>> + Send + Sync>>,
    pub alert_queue_depth: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
}

#[derive(Clone, Debug)]
pub(crate) enum ReadFailure {
    Busy,
    Timeout,
    LeaderCanceled,
    Internal(String),
}

// ============================================================================
// Singleflight + 3s Cache for Run Metrics
// ============================================================================

type MetricsKey = (u64, usize);

struct MetricsFlight {
    id: u64,
    rx: watch::Receiver<Option<Result<RunMetrics, ReadFailure>>>,
}

pub(crate) struct MetricsShare {
    mu: Mutex<MetricsShareInner>,
}

struct MetricsShareInner {
    next_id: u64,
    flights: HashMap<MetricsKey, MetricsFlight>,
}

impl MetricsShare {
    fn new() -> Self {
        Self {
            mu: Mutex::new(MetricsShareInner {
                next_id: 0,
                flights: HashMap::new(),
            }),
        }
    }

    pub(crate) async fn get<F, Fut>(
        self: &Arc<Self>,
        key: MetricsKey,
        compute: F,
    ) -> Result<RunMetrics, ReadFailure>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<RunMetrics, ReadFailure>>,
    {
        loop {
            let lead_or_wait = {
                let mut inner = self.mu.lock();
                if let Some(flight) = inner.flights.get(&key) {
                    Err(flight.rx.clone())
                } else {
                    inner.next_id += 1;
                    let id = inner.next_id;
                    let (tx, rx) = watch::channel(None);
                    inner.flights.insert(key, MetricsFlight { id, rx });
                    Ok((id, tx))
                }
            };

            match lead_or_wait {
                Ok((id, tx)) => {
                    return self.lead(key, id, tx, compute()).await;
                }
                Err(mut rx) => {
                    let result = match rx.wait_for(|v| v.is_some()).await {
                        Ok(guard) => guard
                            .as_ref()
                            .cloned()
                            .unwrap_or(Err(ReadFailure::LeaderCanceled)),
                        Err(_) => Err(ReadFailure::LeaderCanceled),
                    };
                    if matches!(result, Err(ReadFailure::LeaderCanceled)) {
                        continue;
                    }
                    return result;
                }
            }
        }
    }

    async fn lead<Fut>(
        self: &Arc<Self>,
        key: MetricsKey,
        id: u64,
        tx: watch::Sender<Option<Result<RunMetrics, ReadFailure>>>,
        fut: Fut,
    ) -> Result<RunMetrics, ReadFailure>
    where
        Fut: Future<Output = Result<RunMetrics, ReadFailure>>,
    {
        struct LeaderGuard {
            share: Arc<MetricsShare>,
            key: MetricsKey,
            id: u64,
            tx: Option<watch::Sender<Option<Result<RunMetrics, ReadFailure>>>>,
        }

        impl Drop for LeaderGuard {
            fn drop(&mut self) {
                if let Some(tx) = self.tx.take() {
                    {
                        let mut inner = self.share.mu.lock();
                        if inner.flights.get(&self.key).is_some_and(|f| f.id == self.id) {
                            inner.flights.remove(&self.key);
                        }
                    }
                    let _ = tx.send(Some(Err(ReadFailure::LeaderCanceled)));
                }
            }
        }

        let mut guard = LeaderGuard {
            share: Arc::clone(self),
            key,
            id,
            tx: Some(tx),
        };

        let result = fut.await;

        let tx = guard.tx.take().expect("leader tx present");
        match &result {
            Ok(_) => {
                let share_exp = Arc::clone(self);
                tokio::spawn(async move {
                    tokio::time::sleep(METRICS_CACHE_TTL).await;
                    let mut inner = share_exp.mu.lock();
                    if inner.flights.get(&key).is_some_and(|f| f.id == id) {
                        inner.flights.remove(&key);
                    }
                });
            }
            Err(_) => {
                let mut inner = self.mu.lock();
                if inner.flights.get(&key).is_some_and(|f| f.id == id) {
                    inner.flights.remove(&key);
                }
            }
        }
        let _ = tx.send(Some(result.clone()));
        result
    }
}

// ============================================================================
// TryLock + 3s Cache for /api/v1/monitor
// ============================================================================

struct MonitorCache {
    at: Option<Instant>,
    snapshot: Option<MonitorSnapshot>,
    generation: u64,
}

pub(crate) struct MonitorShare {
    mu: AsyncMutex<MonitorCache>,
}

impl MonitorShare {
    fn new() -> Self {
        Self {
            mu: AsyncMutex::new(MonitorCache {
                at: None,
                snapshot: None,
                generation: 0,
            }),
        }
    }

    pub(crate) async fn get(
        self: &Arc<Self>,
        exec: &Arc<executor::Service>,
        timeout: Duration,
    ) -> Result<MonitorSnapshot, ReadFailure> {
        let mut cache = self.mu.try_lock().map_err(|_| ReadFailure::Busy)?;
        let now = Instant::now();
        if let (Some(at), Some(snap)) = (cache.at, cache.snapshot.as_ref()) {
            if now.duration_since(at) < MONITOR_TTL {
                return Ok(snap.clone());
            }
        }

        let cancel = CancellationToken::new();
        let cancel_bg = cancel.clone();
        let exec_bg = Arc::clone(exec);
        let snap = match tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || collect_monitor_snapshot(&exec_bg, &cancel_bg)),
        )
        .await
        {
            Ok(Ok(Ok(s))) => s,
            Ok(Ok(Err(e))) => return Err(e),
            Ok(Err(e)) => return Err(ReadFailure::Internal(e.to_string())),
            Err(_) => {
                cancel.cancel();
                return Err(ReadFailure::Timeout);
            }
        };

        cache.generation += 1;
        let gen = cache.generation;
        cache.at = Some(now);
        cache.snapshot = Some(snap.clone());

        let remaining = MONITOR_TTL.saturating_sub(now.elapsed());
        let share_exp = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(remaining).await;
            let mut cache = share_exp.mu.lock().await;
            if cache.generation == gen {
                cache.at = None;
                cache.snapshot = None;
            }
        });

        Ok(snap)
    }
}

// ============================================================================
// Panic Isolation Wrapper
// ============================================================================

struct CatchUnwindFuture<F>(AssertUnwindSafe<F>);

impl<F: Future> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, String>;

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
                Poll::Ready(Err(msg))
            }
        }
    }
}

// ============================================================================
// Active Listener & Connection Tracking
// ============================================================================

struct ConnTracker {
    active: AtomicUsize,
    zero_notify: Notify,
    handles: Mutex<HashMap<u64, JoinHandle<()>>>,
    next_id: AtomicU64,
}

impl ConnTracker {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            zero_notify: Notify::new(),
            handles: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
        }
    }

    fn spawn<F>(self: &Arc<Self>, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        self.active.fetch_add(1, Ordering::AcqRel);
        let tracker = Arc::clone(self);
        let handle = tokio::spawn(async move {
            struct Guard {
                tracker: Arc<ConnTracker>,
                id: u64,
            }
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.tracker.handles.lock().remove(&self.id);
                    if self.tracker.active.fetch_sub(1, Ordering::AcqRel) == 1 {
                        self.tracker.zero_notify.notify_waiters();
                    }
                }
            }
            let _guard = Guard { tracker, id };
            fut.await;
        });
        self.handles.lock().insert(id, handle);
    }

    async fn drain(&self, timeout: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.zero_notify.notified();
            if self.active.load(Ordering::Acquire) == 0 {
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let handles: Vec<JoinHandle<()>> = self
                    .handles
                    .lock()
                    .drain()
                    .map(|(_, h)| h)
                    .collect();
                for h in handles {
                    h.abort();
                }
                return Err("HTTP server shutdown timed out with active connections".to_string());
            }
        }
    }
}

struct ListenerState {
    accept_cancel: CancellationToken,
    conn_shutdown: CancellationToken,
    accept_handles: Vec<JoinHandle<()>>,
    tracker: Arc<ConnTracker>,
    tcp_addr: Option<SocketAddr>,
    bound_socket: Option<PathBuf>,
}

// ============================================================================
// Server
// ============================================================================

/// HTTP API server for `minicrond`.
pub struct Server {
    pub(crate) version: String,
    pub(crate) store: Arc<Store>,
    pub(crate) logs: Arc<LogStore>,
    pub(crate) exec: Arc<executor::Service>,
    #[allow(dead_code)]
    pub(crate) sched: Arc<Scheduler>,
    pub(crate) superv: Arc<Supervisor>,
    pub(crate) hooks: ServerHooks,
    pub(crate) started: Instant,
    ready: AtomicBool,
    closing: AtomicBool,
    shutdown_token: CancellationToken,
    tcp_enabled: AtomicBool,
    allow_iframe: AtomicBool,
    base_path: RwLock<String>,
    token_hash: RwLock<String>,
    token_mu: Mutex<()>,
    pub(crate) idem_mu: AsyncMutex<()>,
    pub(crate) stream_slots: Arc<Semaphore>,
    pub(crate) sse_read_slots: Arc<Semaphore>,
    read_gate: RwLock<Arc<ReadGate>>,
    pub(crate) metrics: Arc<MetricsShare>,
    pub(crate) monitoring: Arc<MonitorShare>,
    job_defaults: RwLock<Definition>,
    timezone: RwLock<Option<String>>,
    openapi_cache: OnceLock<Bytes>,
    errors_tx: mpsc::Sender<String>,
    errors_rx: Mutex<Option<mpsc::Receiver<String>>>,
    listeners: Mutex<Option<ListenerState>>,
    router: OnceLock<Router>,
    stream_poll_ms: AtomicU64,
    queued_wait_poll_ms: AtomicU64,
    reconcile_backoff_ms: AtomicU64,
}

impl Server {
    /// Creates a new HTTP API server.
    pub fn new(
        version: impl Into<String>,
        store: Arc<Store>,
        logs: Arc<LogStore>,
        exec: Arc<executor::Service>,
        sched: Arc<Scheduler>,
        superv: Arc<Supervisor>,
        hooks: ServerHooks,
    ) -> Arc<Self> {
        let allow_iframe =
            assets::parse_allow_iframe(std::env::var("MINICROND_ALLOW_IFRAME").ok().as_deref());
        let (errors_tx, errors_rx) = mpsc::channel(2);
        let srv = Arc::new(Self {
            version: version.into(),
            store,
            logs,
            exec,
            sched,
            superv,
            hooks,
            started: Instant::now(),
            ready: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            shutdown_token: CancellationToken::new(),
            tcp_enabled: AtomicBool::new(true),
            allow_iframe: AtomicBool::new(allow_iframe),
            base_path: RwLock::new(String::new()),
            token_hash: RwLock::new(String::new()),
            token_mu: Mutex::new(()),
            idem_mu: AsyncMutex::new(()),
            stream_slots: Arc::new(Semaphore::new(64)),
            sse_read_slots: Arc::new(Semaphore::new(4)),
            read_gate: RwLock::new(ReadGate::new(0, 0, Duration::ZERO)),
            metrics: Arc::new(MetricsShare::new()),
            monitoring: Arc::new(MonitorShare::new()),
            job_defaults: RwLock::new(Definition::default()),
            timezone: RwLock::new(None),
            openapi_cache: OnceLock::new(),
            errors_tx,
            errors_rx: Mutex::new(Some(errors_rx)),
            listeners: Mutex::new(None),
            router: OnceLock::new(),
            stream_poll_ms: AtomicU64::new(2000),
            queued_wait_poll_ms: AtomicU64::new(500),
            reconcile_backoff_ms: AtomicU64::new(200),
        });
        let router = build_router(Arc::clone(&srv));
        let _ = srv.router.set(router);
        srv
    }

    /// Configures `MINICROND_BASE_PATH` before listeners start.
    pub fn set_base_path(&self, raw: &str) -> Result<(), String> {
        let validated = assets::validate_base_path(raw)?;
        *self.base_path.write() = validated;
        Ok(())
    }

    pub fn base_path(&self) -> String {
        self.base_path.read().clone()
    }

    /// Configures whether the TCP listener and bearer tokens are enabled.
    /// Must be called before `initialize_token` or `start`.
    pub fn set_tcp_enabled(&self, enabled: bool) {
        self.tcp_enabled.store(enabled, Ordering::Release);
    }

    pub fn tcp_enabled(&self) -> bool {
        self.tcp_enabled.load(Ordering::Acquire)
    }

    /// Overrides the `MINICROND_ALLOW_IFRAME` setting (primarily for tests).
    pub fn set_allow_iframe(&self, allow: bool) {
        self.allow_iframe.store(allow, Ordering::Release);
    }

    /// Configures the shared expensive-read admission gate (`ReadGate`).
    pub fn set_read_limits(&self, slots: usize, budget_bytes: i64, work_timeout: Duration) {
        *self.read_gate.write() = ReadGate::new(slots, budget_bytes, work_timeout);
    }

    pub(crate) fn read_gate(&self) -> Arc<ReadGate> {
        Arc::clone(&self.read_gate.read())
    }

    /// Sets the live default definition fields inherited by API-created and
    /// imported definitions.
    pub fn set_job_defaults(&self, d: Definition) {
        *self.job_defaults.write() = d;
    }

    pub(crate) fn current_job_defaults(&self) -> Definition {
        self.job_defaults.read().clone()
    }

    /// Sets the live `scheduler.timezone` exposed on `GET /api/v1/daemon`.
    pub fn set_timezone(&self, tz: String) {
        *self.timezone.write() = Some(tz);
    }

    pub(crate) fn current_timezone(&self) -> Option<String> {
        self.timezone.read().clone()
    }

    /// Marks the daemon ready or unready for `/readyz`.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    pub(crate) fn shutdown_token(&self) -> &CancellationToken {
        &self.shutdown_token
    }

    /// Rejects new API requests with `503 not_ready` and cancels long-lived
    /// wait/SSE loops while in-flight handlers finish.
    pub fn begin_shutdown(&self) {
        self.closing.store(true, Ordering::Release);
        self.ready.store(false, Ordering::Release);
        self.shutdown_token.cancel();
    }

    pub(crate) fn current_token_hash(&self) -> String {
        self.token_hash.read().clone()
    }

    fn set_token_hash(&self, hash: String) {
        *self.token_hash.write() = hash;
    }

    /// Loads an existing bearer token hash from metadata storage, or issues and
    /// persists a new bearer token if none exists yet.
    ///
    /// Returns the plaintext token ONLY when newly generated; returns `""` when
    /// an existing hash was loaded or TCP is disabled.
    pub fn initialize_token(&self) -> Result<String, StoreError> {
        if !self.tcp_enabled() {
            return Ok(String::new());
        }
        match self.store.meta("token_hash") {
            Ok(hash) => {
                self.set_token_hash(hash);
                Ok(String::new())
            }
            Err(StoreError::NotFound) => self.rotate_token(),
            Err(err) => Err(err),
        }
    }

    /// Issues and persists a new 256-bit random bearer token, returning the
    /// plaintext token once.
    pub fn rotate_token(&self) -> Result<String, StoreError> {
        if !self.tcp_enabled() {
            return Err(StoreError::InvalidInput(
                "bearer tokens are disabled while TCP is disabled".to_string(),
            ));
        }
        let _guard = self.token_mu.lock();
        let mut raw = [0u8; 32];
        getrandom::getrandom(&mut raw).map_err(|e| {
            StoreError::Io(io::Error::other(format!("generate bearer token: {e}")))
        })?;
        let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
        let hash = sha256_hex(token.as_bytes());
        self.store.set_meta("token_hash", &hash)?;
        self.set_token_hash(hash);
        Ok(token)
    }

    /// Takes the listener-error receiver channel (returns `None` if already taken).
    pub fn take_error_rx(&self) -> Option<mpsc::Receiver<String>> {
        self.errors_rx.lock().take()
    }

    /// Alias for [`Server::take_error_rx`].
    pub fn errors_rx(&self) -> Option<mpsc::Receiver<String>> {
        self.take_error_rx()
    }

    /// Returns the bound TCP socket address if TCP is running (useful with `:0`).
    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        self.listeners.lock().as_ref().and_then(|l| l.tcp_addr)
    }

    pub(crate) fn stream_poll_interval(&self) -> Duration {
        Duration::from_millis(self.stream_poll_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn queued_wait_poll(&self) -> Duration {
        Duration::from_millis(self.queued_wait_poll_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn reconcile_backoff(&self) -> Duration {
        Duration::from_millis(self.reconcile_backoff_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn openapi_bytes(&self) -> Bytes {
        self.openapi_cache
            .get_or_init(|| build_openapi_contract(&self.version))
            .clone()
    }

    fn report_serve_error(&self, listener: &str, err: impl std::fmt::Display) {
        self.ready.store(false, Ordering::Release);
        let _ = self
            .errors_tx
            .try_send(format!("serve {listener} HTTP listener: {err}"));
    }

    /// Binds TCP (if enabled) and Unix domain socket (if `socket_path` is
    /// non-empty) BEFORE serving any connections, then starts Hyper HTTP/1.1
    /// accept loops on the current Tokio runtime.
    pub fn start(self: &Arc<Self>, bind: &str, socket_path: Option<&Path>) -> Result<(), String> {
        let tcp_enabled = self.tcp_enabled();
        let socket_path = socket_path.filter(|p| !p.as_os_str().is_empty());
        if !tcp_enabled && socket_path.is_none() {
            return Err("no HTTP listener enabled".to_string());
        }

        // Bind TCP first.
        let mut tcp_listener: Option<TcpListener> = None;
        let mut tcp_addr: Option<SocketAddr> = None;
        if tcp_enabled {
            let std_tcp = std::net::TcpListener::bind(bind)
                .map_err(|e| format!("listen on TCP {bind}: {e}"))?;
            tcp_addr = std_tcp.local_addr().ok();
            std_tcp
                .set_nonblocking(true)
                .map_err(|e| format!("set TCP listener nonblocking: {e}"))?;
            let tokio_tcp = TcpListener::from_std(std_tcp)
                .map_err(|e| format!("register TCP listener: {e}"))?;
            tcp_listener = Some(tokio_tcp);
        }

        // Bind Unix socket next (before spawning TCP serve loop so partial
        // startup errors cleanly release the TCP listener).
        let mut unix_listener: Option<UnixListener> = None;
        let mut bound_socket: Option<PathBuf> = None;
        if let Some(path) = socket_path {
            match listen_unix(path) {
                Ok(std_unix_ln) => {
                    if let Err(err) =
                        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                    {
                        drop(std_unix_ln);
                        let _ = std::fs::remove_file(path);
                        drop(tcp_listener);
                        return Err(format!("set Unix socket permissions: {err}"));
                    }
                    if let Err(err) = std_unix_ln.set_nonblocking(true) {
                        drop(std_unix_ln);
                        let _ = std::fs::remove_file(path);
                        drop(tcp_listener);
                        return Err(format!("set Unix listener nonblocking: {err}"));
                    }
                    match UnixListener::from_std(std_unix_ln) {
                        Ok(ul) => {
                            unix_listener = Some(ul);
                            bound_socket = Some(path.to_path_buf());
                        }
                        Err(err) => {
                            let _ = std::fs::remove_file(path);
                            drop(tcp_listener);
                            return Err(format!("register Unix listener: {err}"));
                        }
                    }
                }
                Err(err) if is_readonly_or_perm(&err) => {
                    // ADR-16: an unwritable data directory must not stop
                    // execution; jobs and workers continue with TCP only.
                    log_error!(
                        "Unix socket unavailable: the data directory is not writable; the local CLI cannot connect",
                        "path" => path.display(),
                        "tcp_enabled" => tcp_enabled,
                        "error" => err
                    );
                }
                Err(err) => {
                    drop(tcp_listener);
                    return Err(err.to_string());
                }
            }
        }

        let accept_cancel = CancellationToken::new();
        let conn_shutdown = CancellationToken::new();
        let tracker = Arc::new(ConnTracker::new());
        let mut accept_handles = Vec::new();

        if let Some(ln) = unix_listener {
            let srv = Arc::clone(self);
            let ac = accept_cancel.clone();
            let cs = conn_shutdown.clone();
            let tr = Arc::clone(&tracker);
            // SAFETY: geteuid has no preconditions or side effects.
            let expected_uid = unsafe { libc::geteuid() };
            accept_handles.push(tokio::spawn(async move {
                serve_unix_loop(srv, ln, expected_uid, ac, cs, tr).await;
            }));
        }

        if let Some(ln) = tcp_listener {
            let srv = Arc::clone(self);
            let ac = accept_cancel.clone();
            let cs = conn_shutdown.clone();
            let tr = Arc::clone(&tracker);
            accept_handles.push(tokio::spawn(async move {
                serve_tcp_loop(srv, ln, ac, cs, tr).await;
            }));
        }

        *self.listeners.lock() = Some(ListenerState {
            accept_cancel,
            conn_shutdown,
            accept_handles,
            tracker,
            tcp_addr,
            bound_socket,
        });

        Ok(())
    }

    /// Gracefully shuts down listeners and active connections up to `timeout`,
    /// aborting any stragglers once the deadline expires.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), String> {
        self.begin_shutdown();
        let state = self.listeners.lock().take();
        let Some(state) = state else {
            return Ok(());
        };

        state.accept_cancel.cancel();
        for handle in state.accept_handles {
            let _ = handle.await;
        }

        state.conn_shutdown.cancel();
        let drain_res = state.tracker.drain(timeout).await;

        if let Some(path) = state.bound_socket {
            // Off the runtime and bounded: the data directory may be stalled.
            let unlink = tokio::task::spawn_blocking(move || std::fs::remove_file(path));
            let _ = tokio::time::timeout(Duration::from_secs(1), unlink).await;
        }

        drain_res
    }

    /// Executes the full middleware chain and Axum router for one HTTP request.
    ///
    /// Middleware order (matching Go's `Server.middleware` exactly):
    /// 1. Panic recovery (`CatchUnwindFuture` -> `500 internal_error`)
    /// 2. Security headers applied to EVERY response
    /// 3. URL length cap (> 2048 -> `414 request_too_large`)
    /// 4. `MINICROND_BASE_PATH` redirect (`301`), mismatch (`404`), or prefix strip
    /// 5. Closing check for API routes (`503 not_ready`)
    /// 6. Constant-time SHA-256 Bearer auth for non-local API routes (`401 unauthorized`)
    /// 7. `LocalPeer(local)` request extension + Axum routing
    /// 8. API media-type allowlist guarantee (even on 404/405)
    pub async fn handle_request(
        self: &Arc<Self>,
        req: Request<Body>,
        local: bool,
    ) -> Response<Body> {
        let allow_iframe = self.allow_iframe.load(Ordering::Acquire);

        // Zero-allocation fast path for periodic `/healthz` probes (bypasses
        // `String` cloning, `Uri` rewriting, and Axum `Router::clone`).
        if req.method() == Method::GET && req.uri().query().is_none() {
            let path = req.uri().path();
            let is_healthz = {
                let base = self.base_path.read();
                if base.is_empty() {
                    path == "/healthz"
                } else {
                    path.strip_prefix(base.as_str()) == Some("/healthz")
                }
            };
            if is_healthz {
                let mut resp = plain_response(StatusCode::OK, "ok\n");
                apply_security_headers(&mut resp, allow_iframe);
                return resp;
            }
        }

        let method = req.method().as_str().to_string();
        let orig_path = req.uri().path().to_string();

        let (mut resp, is_api) = match CatchUnwindFuture(AssertUnwindSafe(
            self.handle_request_inner(req, local),
        ))
        .await
        {
            Ok(pair) => pair,
            Err(panic_msg) => {
                log_error!(
                    "HTTP handler panicked",
                    "method" => &method,
                    "path" => &orig_path,
                    "error" => &panic_msg
                );
                let resp = error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "internal server error",
                );
                (resp, true)
            }
        };

        if is_api {
            ensure_api_content_type(&mut resp);
        }
        apply_security_headers(&mut resp, allow_iframe);
        resp
    }

    async fn handle_request_inner(
        self: &Arc<Self>,
        mut req: Request<Body>,
        local: bool,
    ) -> (Response<Body>, bool) {
        // 1. URL length check (matches Go's `len(r.URL.RequestURI()) > 2048`).
        let request_uri_len = req
            .uri()
            .path_and_query()
            .map(|pq| pq.as_str().len())
            .unwrap_or_else(|| req.uri().to_string().len());
        if request_uri_len > 2048 {
            return (
                error_response(
                    StatusCode::URI_TOO_LONG,
                    "request_too_large",
                    "URL exceeds 2 KiB",
                ),
                true,
            );
        }

        // 2. MINICROND_BASE_PATH handling before routing.
        let base_path = self.base_path();
        if !base_path.is_empty() {
            let path = req.uri().path();
            if path == base_path {
                let mut target = format!("{base_path}/");
                if let Some(q) = req.uri().query() {
                    if !q.is_empty() {
                        target.push('?');
                        target.push_str(q);
                    }
                }
                let mut resp = plain_response(StatusCode::MOVED_PERMANENTLY, "");
                if let Ok(loc) = HeaderValue::from_str(&target) {
                    resp.headers_mut().insert(LOCATION, loc);
                }
                return (resp, false);
            }
            let prefix_with_slash = format!("{base_path}/");
            if !path.starts_with(&prefix_with_slash) {
                return (
                    plain_response(StatusCode::NOT_FOUND, "404 page not found\n"),
                    false,
                );
            }
            let stripped = &path[base_path.len()..];
            let new_pq = match req.uri().query() {
                Some(q) => format!("{stripped}?{q}"),
                None => stripped.to_string(),
            };
            match new_pq.parse::<Uri>() {
                Ok(new_uri) => *req.uri_mut() = new_uri,
                Err(_) => {
                    return (
                        error_response(
                            StatusCode::BAD_REQUEST,
                            "invalid_uri",
                            "invalid request URI",
                        ),
                        true,
                    );
                }
            }
        }

        let path = req.uri().path();
        let is_api = path.starts_with("/api/") || path == "/openapi.json";

        // 3. Closing check on API routes.
        if is_api && self.is_closing() {
            return (
                error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "not_ready",
                    "daemon is shutting down",
                ),
                true,
            );
        }

        // 4. Bearer token authentication on non-local API routes.
        if is_api && !local {
            let auth_ok = req
                .headers()
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|h| h.strip_prefix("Bearer "))
                .is_some_and(|provided| verify_bearer_token(provided, &self.current_token_hash()));
            if !auth_ok {
                let mut resp = error_response(
                    StatusCode::UNAUTHORIZED,
                    "unauthorized",
                    "valid bearer token required",
                );
                resp.headers_mut()
                    .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
                return (resp, true);
            }
        }

        // 5. Tag LocalPeer and dispatch to Axum router.
        req.extensions_mut().insert(LocalPeer(local));
        let router = self
            .router
            .get()
            .expect("router initialized in Server::new")
            .clone();
        let changes_state = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
        if !changes_state {
            let Ok(resp) = router.oneshot(req).await;
            return (resp, is_api);
        }

        // Hyper drops this future as soon as the client disconnects. Go runs a
        // handler to its end regardless, and a state change needs that: dropped
        // halfway, a saved job is never scheduled, an admitted run is never
        // launched, and a reload leaves the workers it stopped down. The
        // handler learns about the disconnect from `ClientGone` instead.
        let gone = CancellationToken::new();
        let _signal_disconnect = gone.clone().drop_guard();
        req.extensions_mut().insert(ClientGone(gone));
        let resp = match tokio::spawn(router.oneshot(req)).await {
            Ok(Ok(resp)) => resp,
            Err(err) => match err.try_into_panic() {
                // Reported by the panic boundary in `handle_request`.
                Ok(payload) => std::panic::resume_unwind(payload),
                // Only a runtime that is shutting down cancels the task.
                Err(_) => std::future::pending().await,
            },
        };
        (resp, is_api)
    }
}

// ============================================================================
// Router Construction (All 36 Routes)
// ============================================================================

fn build_router(srv: Arc<Server>) -> Router {
    Router::new()
        .route("/healthz", get(handlers::healthz))
        .route("/readyz", get(handlers::readyz))
        .route("/openapi.json", get(handlers::openapi))
        .route("/api/v1/daemon", get(handlers::daemon))
        .route("/api/v1/daemon/reload", post(handlers::reload_handler))
        .route(
            "/api/v1/jobs",
            get(handlers::list_jobs).post(handlers::post_job),
        )
        .route(
            "/api/v1/jobs/{name}",
            get(handlers::get_job)
                .put(handlers::put_job)
                .delete(handlers::delete_job),
        )
        .route("/api/v1/jobs/{name}/trigger", post(handlers::trigger_job))
        .route("/api/v1/jobs/{name}/enable", post(handlers::enable_job))
        .route("/api/v1/jobs/{name}/disable", post(handlers::disable_job))
        .route("/api/v1/workers/states", get(handlers::worker_states))
        .route("/api/v1/workers/{name}/start", post(handlers::worker_start))
        .route("/api/v1/workers/{name}/stop", post(handlers::worker_stop))
        .route(
            "/api/v1/workers/{name}/restart",
            post(handlers::worker_restart),
        )
        .route("/api/v1/monitor", get(handlers::monitor))
        .route("/api/v1/metrics/runs", get(handlers::run_metrics))
        .route("/api/v1/metrics/alerts", get(handlers::alert_metrics))
        .route(
            "/api/v1/alert-channels",
            get(handlers::list_alert_channels),
        )
        .route(
            "/api/v1/alert-channels/{name}",
            put(handlers::put_alert_channel).delete(handlers::delete_alert_channel),
        )
        .route(
            "/api/v1/alert-channels/{name}/test",
            post(handlers::test_alert_channel),
        )
        .route("/api/v1/runs", get(handlers::list_runs))
        .route("/api/v1/runs/{id}", get(handlers::get_run))
        .route("/api/v1/runs/{id}/alerts", get(handlers::run_alerts))
        .route("/api/v1/runs/{id}/stop", post(handlers::stop_run))
        .route("/api/v1/runs/{id}/log", get(handlers::run_log))
        .route("/api/v1/runs/{id}/log/raw", get(handlers::run_log_raw))
        .route(
            "/api/v1/runs/{id}/log/stream",
            get(handlers::run_log_stream),
        )
        .route("/api/v1/token/rotate", post(handlers::rotate_token))
        .route("/api/v1/export", get(handlers::export_definitions))
        .route("/api/v1/import/preview", post(handlers::import_preview))
        .route("/api/v1/import/apply", post(handlers::import_apply))
        .route("/assets/{name}", get(handlers::serve_asset))
        .route("/", get(handlers::ui))
        .route("/{*path}", get(handlers::ui))
        .fallback(handlers::fallback_not_found)
        // Body size is strictly enforced in decode_json_body (1 MiB) so oversized
        // JSON payloads return Go's 422 validation_failed envelope.
        .layer(DefaultBodyLimit::disable())
        .with_state(srv)
}

// ============================================================================
// Auth, Security Headers, Media-Type Contract & OpenAPI
// ============================================================================

fn verify_bearer_token(provided: &str, expected_hex: &str) -> bool {
    let Some(expected) = decode_hex_32(expected_hex) else {
        return false;
    };
    let digest = Sha256::digest(provided.as_bytes());
    bool::from(digest.as_slice().ct_eq(&expected))
}

fn decode_hex_32(s: &str) -> Option<[u8; 32]> {
    let bytes = s.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = hex_nibble(bytes[2 * i])?;
        let lo = hex_nibble(bytes[2 * i + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn apply_security_headers(resp: &mut Response<Body>, allow_iframe: bool) {
    let headers = resp.headers_mut();
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    if !allow_iframe {
        headers.insert(
            HeaderName::from_static("x-frame-options"),
            HeaderValue::from_static("DENY"),
        );
    }
    headers.insert(
        HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(assets::csp_header(allow_iframe)),
    );
}

fn ensure_api_content_type(resp: &mut Response<Body>) {
    let allowed = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let media = ct.split(';').next().unwrap_or("").trim();
            matches!(
                media,
                "application/json" | "text/plain" | "text/event-stream" | "application/toml"
            )
        });
    if !allowed {
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
    }
}

fn build_openapi_contract(version: &str) -> Bytes {
    if let Ok(mut doc) = serde_json::from_slice::<serde_json::Value>(assets::OPENAPI_JSON) {
        if let Some(info) = doc.get_mut("info").and_then(|v| v.as_object_mut()) {
            info.insert(
                "version".to_string(),
                serde_json::Value::String(version.to_string()),
            );
        }
        if let Ok(encoded) = to_go_json(&doc) {
            return Bytes::from(encoded);
        }
    }
    Bytes::from_static(assets::OPENAPI_JSON)
}

// ============================================================================
// Dual TCP + Unix Socket HTTP/1.1 Server & SO_PEERCRED
// ============================================================================

fn is_readonly_or_perm(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(libc::EROFS)
}

fn listen_unix(path: &Path) -> io::Result<std_unix::UnixListener> {
    remove_stale_unix_socket(path)?;
    std_unix::UnixListener::bind(path)
}

/// Inspects `path` with `lstat`, verifies it is a socket, probes with a 100ms
/// connect timeout (failing if already in use), and removes stale sockets on
/// `ConnectionRefused` or `NotFound`.
pub(crate) fn remove_stale_unix_socket(path: &Path) -> io::Result<()> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    if !meta.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "Unix socket path {} exists and is not a socket",
                path.display()
            ),
        ));
    }

    match probe_unix_socket(path, Duration::from_millis(100)) {
        Ok(()) => {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("Unix socket path {} is already in use", path.display()),
            ));
        }
        Err(err)
            if err.kind() == io::ErrorKind::ConnectionRefused
                || err.kind() == io::ErrorKind::NotFound =>
        {
            std::fs::remove_file(path)?;
            Ok(())
        }
        Err(err) => Err(err),
    }
}

fn probe_unix_socket(path: &Path, timeout: Duration) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::FromRawFd;

    // SAFETY: Standard POSIX non-blocking AF_UNIX SOCK_STREAM connect with poll(2) timeout.
    unsafe {
        let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let _owned = std::os::fd::OwnedFd::from_raw_fd(fd);

        let bytes = path.as_os_str().as_bytes();
        let mut addr: libc::sockaddr_un = std::mem::zeroed();
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        if bytes.len() >= addr.sun_path.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix socket path too long",
            ));
        }
        for (dst, &src) in addr.sun_path.iter_mut().zip(bytes.iter()) {
            *dst = src as libc::c_char;
        }
        let len = std::mem::offset_of!(libc::sockaddr_un, sun_path) + bytes.len() + 1;

        let rc = libc::connect(
            fd,
            (&addr as *const libc::sockaddr_un).cast::<libc::sockaddr>(),
            len as libc::socklen_t,
        );
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EINPROGRESS)
            && err.raw_os_error() != Some(libc::EAGAIN)
        {
            return Err(err);
        }

        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        let ms = timeout.as_millis().min(i32::MAX as u128) as libc::c_int;
        let prc = libc::poll(&mut pfd, 1, ms);
        if prc == 0 {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "probe Unix socket timed out",
            ));
        }
        if prc < 0 {
            return Err(io::Error::last_os_error());
        }
        let mut so_err: libc::c_int = 0;
        let mut opt_len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        if libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            (&mut so_err as *mut libc::c_int).cast(),
            &mut opt_len,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        if so_err != 0 {
            return Err(io::Error::from_raw_os_error(so_err));
        }
        Ok(())
    }
}

fn is_transient_accept_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || matches!(err.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

async fn serve_tcp_loop(
    srv: Arc<Server>,
    listener: TcpListener,
    accept_cancel: CancellationToken,
    conn_shutdown: CancellationToken,
    tracker: Arc<ConnTracker>,
) {
    loop {
        let accepted = tokio::select! {
            _ = accept_cancel.cancelled() => return,
            res = listener.accept() => res,
        };
        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(err) if is_transient_accept_error(&err) => {
                log_warn!("transient TCP accept error", "error" => err);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Err(err) => {
                srv.report_serve_error("tcp", err);
                return;
            }
        };
        let _ = stream.set_nodelay(true);
        let srv_c = Arc::clone(&srv);
        let cs = conn_shutdown.clone();
        tracker.spawn(async move {
            serve_http1_connection(srv_c, TokioIo::new(stream), false, cs).await;
        });
    }
}

async fn serve_unix_loop(
    srv: Arc<Server>,
    listener: UnixListener,
    expected_uid: u32,
    accept_cancel: CancellationToken,
    conn_shutdown: CancellationToken,
    tracker: Arc<ConnTracker>,
) {
    loop {
        let accepted = tokio::select! {
            _ = accept_cancel.cancelled() => return,
            res = listener.accept() => res,
        };
        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(err) if is_transient_accept_error(&err) => {
                log_warn!("transient Unix accept error", "error" => err);
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            Err(err) => {
                srv.report_serve_error("unix", err);
                return;
            }
        };

        // SO_PEERCRED peer authentication (matching Go's peerListener.Accept):
        // accept only the daemon's own effective UID or root (UID 0).
        let authorized = stream
            .peer_cred()
            .is_ok_and(|cred| cred.uid() == expected_uid || cred.uid() == 0);
        if !authorized {
            drop(stream);
            continue;
        }

        let srv_c = Arc::clone(&srv);
        let cs = conn_shutdown.clone();
        tracker.spawn(async move {
            serve_http1_connection(srv_c, TokioIo::new(stream), true, cs).await;
        });
    }
}

/// How long a client may accept no response bytes, or leave a request body
/// unfinished. A stalled client would otherwise keep its read slot forever.
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(15);

/// Connection IO that fails when writes make no progress for
/// [`RESPONSE_WRITE_TIMEOUT`]. The timer exists only while a write is blocked,
/// so idle streams and clients that keep up never arm one.
struct WriteDeadline<I> {
    io: I,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<I> WriteDeadline<I> {
    fn check<T>(&mut self, cx: &mut Context<'_>, res: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if res.is_ready() {
            self.timer = None;
            return res;
        }
        self.timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(RESPONSE_WRITE_TIMEOUT)))
            .as_mut()
            .poll(cx)
            .map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<I: hyper::rt::Read + Unpin> hyper::rt::Read for WriteDeadline<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: hyper::rt::Write + Unpin> hyper::rt::Write for WriteDeadline<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let res = Pin::new(&mut self.io).poll_write(cx, buf);
        self.check(cx, res)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let res = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.check(cx, res)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let res = Pin::new(&mut self.io).poll_flush(cx);
        self.check(cx, res)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let res = Pin::new(&mut self.io).poll_shutdown(cx);
        self.check(cx, res)
    }
}

async fn serve_http1_connection<I>(
    srv: Arc<Server>,
    io: I,
    local: bool,
    conn_shutdown: CancellationToken,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
        let srv = Arc::clone(&srv);
        async move {
            let (parts, body) = req.into_parts();
            let axum_req = Request::from_parts(parts, Body::new(body));
            Ok::<_, Infallible>(srv.handle_request(axum_req, local).await)
        }
    });

    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5))
        .max_buf_size(64 * 1024);

    let conn = builder.serve_connection(WriteDeadline { io, timer: None }, svc);
    tokio::pin!(conn);

    tokio::select! {
        _ = conn.as_mut() => {}
        _ = conn_shutdown.cancelled() => {
            conn.as_mut().graceful_shutdown();
            let _ = conn.await;
        }
    }
}

// ============================================================================
// Comprehensive Unit & Integration Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use http_body_util::BodyExt as _;
    use std::io::Read as _;
    use std::sync::atomic::AtomicUsize;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpStream, UnixStream};

    use crate::executor::QueueOptions;
    use crate::logstore::{self, WriterOptions, STDOUT};
    use crate::model::{KIND_JOB, KIND_WORKER, SOURCE_CONFIG};
    use crate::procstats;
    use crate::sqlite::Options as SqliteOptions;

    struct TestEnv {
        _dir: TempDir,
        store: Arc<Store>,
        logs: Arc<LogStore>,
        exec: Arc<executor::Service>,
        superv: Arc<Supervisor>,
        server: Arc<Server>,
        token: String,
    }

    fn setup_with_hooks(hooks: ServerHooks) -> TestEnv {
        let dir = TempDir::new().expect("tempdir");
        let store = Store::open(dir.path(), SqliteOptions::default()).expect("open store");
        let logs = LogStore::new(dir.path().join("logs")).expect("open logstore");
        let exec = executor::Service::new(
            Arc::clone(&store),
            Arc::clone(&logs),
            4,
            0,
            None,
            QueueOptions::default(),
        );
        let sched = Scheduler::new(Arc::clone(&store), Arc::clone(&exec));
        let superv = Supervisor::new(Arc::clone(&store), Arc::clone(&exec), None);
        let server = Server::new(
            "0.10.4-test",
            Arc::clone(&store),
            Arc::clone(&logs),
            Arc::clone(&exec),
            sched,
            Arc::clone(&superv),
            hooks,
        );
        let token = server.initialize_token().expect("initialize token");
        assert!(!token.is_empty(), "initial token must be issued once");
        TestEnv {
            _dir: dir,
            store,
            logs,
            exec,
            superv,
            server,
            token,
        }
    }

    fn setup() -> TestEnv {
        setup_with_hooks(ServerHooks::default())
    }

    async fn call(
        srv: &Arc<Server>,
        local: bool,
        method: &str,
        uri: &str,
        token: &str,
        body: &str,
        extra_headers: &[(&str, &str)],
    ) -> (StatusCode, axum::http::HeaderMap, Bytes) {
        let mut builder = Request::builder().method(method).uri(uri);
        if !body.is_empty() {
            builder = builder.header(CONTENT_TYPE, "application/json");
        }
        if !token.is_empty() {
            builder = builder.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        for (k, v) in extra_headers {
            builder = builder.header(*k, *v);
        }
        let req = builder
            .body(Body::from(body.to_string()))
            .expect("build request");
        let resp = srv.handle_request(req, local).await;
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        (status, headers, bytes)
    }

    fn parse_json(bytes: &[u8]) -> serde_json::Value {
        serde_json::from_slice(bytes)
            .unwrap_or_else(|e| panic!("invalid JSON {:?}: {e}", String::from_utf8_lossy(bytes)))
    }

    async fn http1_raw_request<S>(mut stream: S, raw: &str) -> String
    where
        S: AsyncReadExt + AsyncWriteExt + Unpin,
    {
        stream.write_all(raw.as_bytes()).await.expect("write req");
        stream.flush().await.expect("flush");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.expect("read resp");
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[tokio::test]
    async fn real_tcp_and_unix_socket_auth_and_token_rotate() {
        let env = setup();
        env.server.set_ready(true);
        let sock_path = env._dir.path().join("minicrond.sock");
        env.server
            .start("127.0.0.1:0", Some(&sock_path))
            .expect("start dual listeners");

        // Verify socket permissions are 0600.
        let mode = std::fs::metadata(&sock_path)
            .expect("stat sock")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        let tcp_addr = env.server.tcp_addr().expect("tcp addr");

        // 1. TCP without token -> 401 + WWW-Authenticate: Bearer
        let tcp_stream = TcpStream::connect(tcp_addr).await.expect("tcp connect");
        let resp = http1_raw_request(
            tcp_stream,
            "GET /api/v1/daemon HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401"), "resp={resp}");
        assert!(resp.to_ascii_lowercase().contains("www-authenticate: bearer"));

        // 2. TCP with valid Bearer token -> 200
        let tcp_stream = TcpStream::connect(tcp_addr).await.expect("tcp connect");
        let resp = http1_raw_request(
            tcp_stream,
            &format!(
                "GET /api/v1/daemon HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
                env.token
            ),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "resp={resp}");
        assert!(resp.contains("0.10.4-test"));

        // 3. TCP token rotate -> 403 local_only
        let tcp_stream = TcpStream::connect(tcp_addr).await.expect("tcp connect");
        let resp = http1_raw_request(
            tcp_stream,
            &format!(
                "POST /api/v1/token/rotate HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
                env.token
            ),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 403"), "resp={resp}");
        assert!(resp.contains("local_only"));

        // 4. Unix socket (SO_PEERCRED same UID) without Bearer -> 200 & rotate succeeds!
        let unix_stream = UnixStream::connect(&sock_path).await.expect("unix connect");
        let resp = http1_raw_request(
            unix_stream,
            "POST /api/v1/token/rotate HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "resp={resp}");
        let body_part = resp.split("\r\n\r\n").nth(1).unwrap_or("");
        let rotated = parse_json(body_part.as_bytes());
        let new_token = rotated["token"].as_str().expect("new token");
        assert_ne!(new_token, env.token);
        assert_eq!(rotated["fingerprint"].as_str().unwrap().len(), 12);

        // 5. Old token now rejected on TCP, new token accepted!
        let tcp_stream = TcpStream::connect(tcp_addr).await.expect("tcp connect");
        let resp = http1_raw_request(
            tcp_stream,
            &format!(
                "GET /api/v1/daemon HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
                env.token
            ),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 401"), "old token must fail: {resp}");

        let tcp_stream = TcpStream::connect(tcp_addr).await.expect("tcp connect");
        let resp = http1_raw_request(
            tcp_stream,
            &format!(
                "GET /api/v1/daemon HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {new_token}\r\nConnection: close\r\n\r\n"
            ),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200"), "new token must succeed: {resp}");

        // 6. Stale check refuses while active listener is bound.
        assert!(remove_stale_unix_socket(&sock_path).is_err());

        // 7. Graceful shutdown cleans up socket and stops listeners.
        env.server
            .shutdown(Duration::from_secs(2))
            .await
            .expect("shutdown");
        assert!(!sock_path.exists(), "socket unlinked on clean shutdown");

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn healthz_readyz_openapi_and_closing_503() {
        let env = setup();
        let (st, _, body) = call(&env.server, false, "GET", "/healthz", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(&body[..], b"ok\n");

        let (st, _, body) = call(&env.server, false, "GET", "/readyz", "", "", &[]).await;
        assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(parse_json(&body)["error"]["code"], "not_ready");

        env.server.set_ready(true);
        let (st, _, body) = call(&env.server, false, "GET", "/readyz", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(&body[..], b"ready\n");

        // OpenAPI requires bearer auth over TCP and embeds server version.
        let (st, _, _) = call(&env.server, false, "GET", "/openapi.json", "", "", &[]).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
        let (st, hdrs, body) = call(
            &env.server,
            false,
            "GET",
            "/openapi.json",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "application/json");
        let doc = parse_json(&body);
        assert_eq!(doc["openapi"], "3.1.0");
        assert_eq!(doc["info"]["version"], "0.10.4-test");

        // begin_shutdown rejects API routes with 503 not_ready.
        env.server.begin_shutdown();
        let (st, _, body) = call(
            &env.server,
            false,
            "GET",
            "/api/v1/daemon",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(parse_json(&body)["error"]["code"], "not_ready");

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn jobs_crud_preconditions_config_readonly_and_reconcile() {
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let rc = Arc::clone(&reconcile_calls);
        let hooks = ServerHooks {
            reconcile: Some(Arc::new(move || {
                let rc = Arc::clone(&rc);
                Box::pin(async move {
                    rc.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            })),
            ..Default::default()
        };
        let env = setup_with_hooks(hooks);

        // Create job via POST with If-None-Match: *
        let (st, _, body) = call(
            &env.server,
            false,
            "POST",
            "/api/v1/jobs",
            &env.token,
            r#"{"name":"alpha","command":"echo hi"}"#,
            &[("If-None-Match", "*")],
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={}", String::from_utf8_lossy(&body));
        let saved = parse_json(&body);
        assert_eq!(saved["name"], "alpha");
        assert_eq!(saved["revision"], 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 1);

        // Duplicate create with If-None-Match: * -> 412 revision_conflict
        let (st, _, body) = call(
            &env.server,
            false,
            "POST",
            "/api/v1/jobs",
            &env.token,
            r#"{"name":"alpha","command":"echo hi"}"#,
            &[("If-None-Match", "*")],
        )
        .await;
        assert_eq!(st, StatusCode::PRECONDITION_FAILED);
        assert_eq!(parse_json(&body)["error"]["code"], "revision_conflict");

        // Invalid preconditions -> 400 invalid_precondition
        for hdrs in [
            vec![("If-None-Match", "1")],
            vec![("If-None-Match", "*"), ("If-Match", "1")],
            vec![("If-Match", "0")],
            vec![("If-Match", "abc")],
        ] {
            let (st, _, body) = call(
                &env.server,
                false,
                "PUT",
                "/api/v1/jobs/alpha",
                &env.token,
                r#"{"command":"echo hi"}"#,
                &hdrs,
            )
            .await;
            assert_eq!(st, StatusCode::BAD_REQUEST);
            assert_eq!(parse_json(&body)["error"]["code"], "invalid_precondition");
        }

        // Unknown field -> 422 validation_failed
        let (st, _, body) = call(
            &env.server,
            false,
            "PUT",
            "/api/v1/jobs/alpha",
            &env.token,
            r#"{"command":"true","bogus_field":1}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(parse_json(&body)["error"]["code"], "validation_failed");

        // GET /api/v1/jobs/alpha returns ETag: 1
        let (st, hdrs, body) = call(
            &env.server,
            false,
            "GET",
            "/api/v1/jobs/alpha",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs["etag"], "1");
        let detail = parse_json(&body);
        assert_eq!(detail["definition"]["name"], "alpha");
        assert_eq!(detail["active_runs"], 0);

        // Update with wrong If-Match -> 412; matching If-Match -> 200 rev 2
        let (st, _, _) = call(
            &env.server,
            false,
            "PUT",
            "/api/v1/jobs/alpha",
            &env.token,
            r#"{"command":"echo v2"}"#,
            &[("If-Match", "99")],
        )
        .await;
        assert_eq!(st, StatusCode::PRECONDITION_FAILED);

        let (st, _, body) = call(
            &env.server,
            false,
            "PUT",
            "/api/v1/jobs/alpha",
            &env.token,
            r#"{"command":"echo v2"}"#,
            &[("If-Match", "\"1\"")],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["revision"], 2);

        // Disable & Enable
        let (st, _, body) = call(
            &env.server,
            false,
            "POST",
            "/api/v1/jobs/alpha/disable",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["enabled"], false);

        let (st, _, body) = call(
            &env.server,
            false,
            "POST",
            "/api/v1/jobs/alpha/enable",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["enabled"], true);

        // Config-owned definition is read-only for PUT, DELETE, enable, disable, trigger!
        let mut cfg_job = Definition {
            name: "cfg-job".to_string(),
            kind: KIND_JOB.to_string(),
            source: SOURCE_CONFIG.to_string(),
            command: "true".to_string(),
            schedule: "@daily".to_string(),
            ..Default::default()
        };
        crate::config::validate_definition(&mut cfg_job, None).unwrap();
        env.store.sync_config_definitions(&[cfg_job]).unwrap();

        for (method, path, payload) in [
            ("PUT", "/api/v1/jobs/cfg-job", r#"{"command":"false"}"#),
            ("DELETE", "/api/v1/jobs/cfg-job", ""),
            ("POST", "/api/v1/jobs/cfg-job/disable", ""),
            ("POST", "/api/v1/jobs/cfg-job/enable", ""),
            ("POST", "/api/v1/jobs/cfg-job/trigger", ""),
        ] {
            let (st, _, body) =
                call(&env.server, false, method, path, &env.token, payload, &[]).await;
            assert_eq!(st, StatusCode::FORBIDDEN, "{method} {path}");
            assert_eq!(parse_json(&body)["error"]["code"], "read_only");
        }

        // Delete alpha -> 200, then GET -> 404
        let (st, _, body) = call(
            &env.server,
            false,
            "DELETE",
            "/api/v1/jobs/alpha",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["deleted"], true);

        let (st, _, _) = call(
            &env.server,
            false,
            "GET",
            "/api/v1/jobs/alpha",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn trigger_idempotency_wait_runs_list_and_stop() {
        let env = setup();

        // Create two jobs: quick and slow.
        let (st, _, _) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs",
            "",
            r#"{"name":"quick","command":"echo hello_world"}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (st, _, _) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs",
            "",
            r#"{"name":"slow","command":"sleep 30"}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // Trigger quick with Idempotency-Key + wait=true -> 200 succeeded
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs/quick/trigger?wait=true&timeout=10",
            "",
            "",
            &[("Idempotency-Key", "k1")],
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={}", String::from_utf8_lossy(&body));
        let run1 = parse_json(&body);
        assert_eq!(run1["status"], "succeeded");
        let run1_id = run1["run_id"].as_str().unwrap().to_string();

        // Replay same Idempotency-Key on same job -> 200 same run_id
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs/quick/trigger",
            "",
            "",
            &[("Idempotency-Key", "k1")],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["run_id"], run1_id);

        // Same Idempotency-Key on DIFFERENT job -> 409 idempotency_conflict
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs/slow/trigger",
            "",
            "",
            &[("Idempotency-Key", "k1")],
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(parse_json(&body)["error"]["code"], "idempotency_conflict");

        // Trigger slow without wait -> 202, then stop it -> 202
        let (st, _, body) =
            call(&env.server, true, "POST", "/api/v1/jobs/slow/trigger", "", "", &[]).await;
        assert_eq!(st, StatusCode::ACCEPTED);
        let slow_id = parse_json(&body)["run_id"].as_str().unwrap().to_string();

        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            &format!("/api/v1/runs/{slow_id}/stop"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(parse_json(&body)["stopping"], true);

        // GET /api/v1/runs with filter & pagination
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            "/api/v1/runs?limit=1&filter=manual",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let page1 = parse_json(&body);
        assert_eq!(page1["items"].as_array().unwrap().len(), 1);
        assert!(!page1["next_before"].as_str().unwrap().is_empty());

        // Invalid filter -> 400 invalid_filter
        let (st, _, body) =
            call(&env.server, true, "GET", "/api/v1/runs?filter=bogus", "", "", &[]).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(parse_json(&body)["error"]["code"], "invalid_filter");

        // GET /api/v1/runs/{id} & /alerts
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run1_id}"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["run_id"], run1_id);

        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run1_id}/alerts"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(parse_json(&body)["items"].is_array());

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn workers_lifecycle_including_config_owned_workers() {
        let env = setup();

        // Sync a config-owned worker (autostart = false so test controls it explicitly).
        let mut cfg_worker = Definition {
            name: "w-cfg".to_string(),
            kind: KIND_WORKER.to_string(),
            source: SOURCE_CONFIG.to_string(),
            command: "sleep 30".to_string(),
            autostart: Some(false),
            ..Default::default()
        };
        crate::config::validate_definition(&mut cfg_worker, None).unwrap();
        env.store.sync_config_definitions(&[cfg_worker]).unwrap();

        // Start, states, restart, stop all work for config-owned workers!
        let (st, _, body) =
            call(&env.server, true, "POST", "/api/v1/workers/w-cfg/start", "", "", &[]).await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(parse_json(&body)["starting"], true);

        let (st, _, body) =
            call(&env.server, true, "GET", "/api/v1/workers/states", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert!(parse_json(&body)["items"]["w-cfg"].is_object());

        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/workers/w-cfg/restart",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(parse_json(&body)["restarting"], true);

        let (st, _, body) =
            call(&env.server, true, "POST", "/api/v1/workers/w-cfg/stop", "", "", &[]).await;
        assert_eq!(st, StatusCode::ACCEPTED);
        assert_eq!(parse_json(&body)["held"], true);

        // Missing worker -> 404
        let (st, _, _) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/workers/no-such-worker/start",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        env.superv.shutdown(Duration::from_secs(2)).await.unwrap();
        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn logs_json_raw_and_sse_with_gap_last_event_id_and_done() {
        let env = setup();
        env.server.stream_poll_ms.store(50, Ordering::Relaxed);

        let (st, _, _) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs",
            "",
            r#"{"name":"logger","command":"true"}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let (def, hash) = env.store.definition("logger").unwrap();

        let run_id = uuid::Uuid::now_v7().to_string();
        let run = crate::model::Run {
            id: run_id.clone(),
            definition_id: def.id,
            job: def.name.clone(),
            kind: KIND_JOB.to_string(),
            revision: def.revision,
            definition_hash: hash,
            status: "succeeded".to_string(),
            trigger: "manual".to_string(),
            attempt: 1,
            queued_at: chrono::Utc::now(),
            ..Default::default()
        };
        env.store.create_run(&run).unwrap();

        // Invalid UUID -> 400 invalid_run_id
        let (st, _, body) =
            call(&env.server, true, "GET", "/api/v1/runs/not-a-uuid/log", "", "", &[]).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(parse_json(&body)["error"]["code"], "invalid_run_id");

        // Write stdout, stderr, system frames and seal.
        let writer = env
            .logs
            .open(&run_id, "logger", KIND_JOB, WriterOptions::default())
            .unwrap();
        writer.write(STDOUT, b"line one", 0).unwrap();
        writer.write(logstore::STDERR, b"err two", 0).unwrap();
        writer.write(logstore::SYSTEM, b"sys three", 0).unwrap();
        env.logs.close(&run_id).unwrap();

        // 1. JSON log page
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let items = parse_json(&body)["items"].as_array().unwrap().clone();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["sequence"], 1);
        assert_eq!(items[1]["stream"], 2);
        assert_eq!(items[2]["stream"], 3);

        // 2. Raw log download
        let (st, hdrs, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log/raw"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "text/plain; charset=utf-8");
        assert!(hdrs["content-disposition"]
            .to_str()
            .unwrap()
            .contains(&format!("{run_id}.log")));
        assert_eq!(
            String::from_utf8_lossy(&body),
            "line one\n[err] err two\n[minicrond] sys three\n"
        );

        // 3. SSE stream from start -> line x3, backlog_done, done
        let (st, hdrs, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log/stream"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "text/event-stream");
        assert_eq!(hdrs["cache-control"], "no-cache, no-store");
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("id: 1\nevent: line\n"), "sse={text}");
        assert!(text.contains("id: 3\nevent: line\n"), "sse={text}");
        assert!(text.contains("event: backlog_done\ndata: {}\n\n"), "sse={text}");
        assert!(text.contains("event: done\ndata: {}\n\n"), "sse={text}");

        // 4. SSE with Last-Event-ID=1 resumes from seq 2
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log/stream"),
            "",
            "",
            &[("Last-Event-ID", "1")],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let text = String::from_utf8_lossy(&body);
        assert!(!text.contains("id: 1\nevent: line\n"), "sse={text}");
        assert!(text.contains("id: 2\nevent: line\n"), "sse={text}");
        assert!(text.contains("id: 3\nevent: line\n"), "sse={text}");

        // 5. SSE retention gap event: drop first chunk by creating a small log_max drop_old run.
        let gap_run_id = uuid::Uuid::now_v7().to_string();
        let mut gap_run = run.clone();
        gap_run.id = gap_run_id.clone();
        env.store.create_run(&gap_run).unwrap();
        let gap_writer = env
            .logs
            .open(
                &gap_run_id,
                "logger",
                KIND_JOB,
                WriterOptions {
                    max_bytes: 2 << 20,
                    drop_new: false,
                    ..Default::default()
                },
            )
            .unwrap();
        // Write > 3 MiB to trigger chunk rotation and dropping of chunk 1.
        let big_line = vec![b'x'; 64 << 10];
        for _ in 0..60 {
            gap_writer.write(STDOUT, &big_line, 0).unwrap();
        }
        env.logs.close(&gap_run_id).unwrap();

        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{gap_run_id}/log/stream?after=1"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("event: gap\n"), "expected gap event in sse: {}", &text[..text.len().min(400)]);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn monitor_metrics_caching_and_read_gate_503_busy() {
        let env = setup();

        // Monitor returns 200 and caches for 3s (same sampled_at).
        let (st, _, b1) = call(&env.server, true, "GET", "/api/v1/monitor", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        let m1 = parse_json(&b1);
        assert_eq!(m1["supported"], procstats::SUPPORTED);
        assert_eq!(m1["daemon_pid"], std::process::id());
        let (st, _, b2) = call(&env.server, true, "GET", "/api/v1/monitor", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&b2)["sampled_at"], m1["sampled_at"]);

        // Metrics runs works and clamps buckets.
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            "/api/v1/metrics/runs?range=24h&buckets=12",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let metrics = parse_json(&body);
        assert_eq!(metrics["buckets"].as_array().unwrap().len(), 12);

        // ReadGate saturation -> 503 read_busy + Retry-After: 1
        env.server
            .set_read_limits(1, 8 << 20, Duration::from_secs(5));
        let held = env
            .server
            .read_gate()
            .acquire(8 << 20, Duration::ZERO, false)
            .await
            .unwrap();
        let (st, hdrs, body) = call(&env.server, true, "GET", "/api/v1/monitor", "", "", &[]).await;
        assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(hdrs["retry-after"], "1");
        assert_eq!(parse_json(&body)["error"]["code"], "read_busy");
        drop(held);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn alert_channels_crud_redaction_and_delete_codes() {
        let channels: Arc<Mutex<Vec<AlertChannel>>> = Arc::new(Mutex::new(Vec::new()));
        let ch_list = Arc::clone(&channels);
        let ch_save = Arc::clone(&channels);
        let ch_del = Arc::clone(&channels);

        let hooks = ServerHooks {
            alert_channels: Some(Arc::new(move || ch_list.lock().clone())),
            save_alert_channel: Some(Arc::new(move |mut ch: AlertChannel| {
                let ch_save = Arc::clone(&ch_save);
                Box::pin(async move {
                    let mut guard = ch_save.lock();
                    if let Some(existing) = guard.iter_mut().find(|c| c.name == ch.name) {
                        if ch.bot_token.is_empty() {
                            ch.bot_token = existing.bot_token.clone();
                        }
                        *existing = ch.clone();
                    } else {
                        guard.push(ch.clone());
                    }
                    Ok(ch)
                })
            })),
            delete_alert_channel: Some(Arc::new(move |name: String, remove_refs: bool| {
                let ch_del = Arc::clone(&ch_del);
                Box::pin(async move {
                    if name == "ref-ch" && !remove_refs {
                        return Err(AlertMutationError::Referenced(
                            "referenced by job".to_string(),
                        ));
                    }
                    if name == "cfg-ch" {
                        return Err(AlertMutationError::ReadOnly(
                            "config-owned reference".to_string(),
                        ));
                    }
                    let mut guard = ch_del.lock();
                    let before = guard.len();
                    guard.retain(|c| c.name != name);
                    if guard.len() == before {
                        return Err(AlertMutationError::NotFound("not found".to_string()));
                    }
                    Ok(())
                })
            })),
            test_alert_channel: Some(Arc::new(|name: String| {
                Box::pin(async move {
                    if name == "ops" {
                        Ok(())
                    } else {
                        Err(AlertTestError::DeliveryFailed("upstream down".to_string()))
                    }
                })
            })),
            alert_queue_depth: Some(Arc::new(|| 7)),
            ..Default::default()
        };

        let env = setup_with_hooks(hooks);

        // Malformed JSON must never echo credentials!
        let (st, _, body) = call(
            &env.server,
            true,
            "PUT",
            "/api/v1/alert-channels/ops",
            "",
            r#"{"type":"telegram","bot_token":"123:SUPERSECRET","unknown":1}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!String::from_utf8_lossy(&body).contains("SUPERSECRET"));
        assert_eq!(
            parse_json(&body)["error"]["message"],
            "invalid alert channel JSON"
        );

        // Create channel -> 200 redacted (has_bot_token=true, no bot_token echoed)
        let (st, _, body) = call(
            &env.server,
            true,
            "PUT",
            "/api/v1/alert-channels/ops",
            "",
            r#"{"type":"telegram","bot_token":"12345:AbCd_Ef-12","chat_id":"-100999"}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK, "body={}", String::from_utf8_lossy(&body));
        assert!(!String::from_utf8_lossy(&body).contains("AbCd_Ef"));
        let saved = parse_json(&body);
        assert_eq!(saved["has_bot_token"], true);
        assert_eq!(saved["batch_window"], 10);

        // Edit without bot_token retains saved credential!
        let (st, _, body) = call(
            &env.server,
            true,
            "PUT",
            "/api/v1/alert-channels/ops",
            "",
            r#"{"type":"telegram","chat_id":"-100888","batch_window":30}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["has_bot_token"], true);
        assert_eq!(parse_json(&body)["batch_window"], 30);

        // GET list redacts secrets
        let (st, _, body) =
            call(&env.server, true, "GET", "/api/v1/alert-channels", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert!(!String::from_utf8_lossy(&body).contains("AbCd_Ef"));

        // Test channel -> 200
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/alert-channels/ops/test",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["sent"], true);

        // Alert metrics
        let (st, _, body) =
            call(&env.server, true, "GET", "/api/v1/metrics/alerts", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["queue_depth"], 7);

        // Delete error status codes: 409 channel_referenced, 409 read_only, 404 not_found, 200 deleted
        let (st, _, body) = call(
            &env.server,
            true,
            "DELETE",
            "/api/v1/alert-channels/ref-ch",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(parse_json(&body)["error"]["code"], "channel_referenced");

        let (st, _, body) = call(
            &env.server,
            true,
            "DELETE",
            "/api/v1/alert-channels/cfg-ch?remove_from_definitions=true",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(parse_json(&body)["error"]["code"], "read_only");

        let (st, _, body) = call(
            &env.server,
            true,
            "DELETE",
            "/api/v1/alert-channels/ops",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["deleted"], true);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn export_import_round_trip_and_hash_mismatch() {
        let env = setup();

        // Create one API job and one config-owned job.
        call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs",
            "",
            r#"{"name":"api-job","command":"echo ok","schedule":"@hourly"}"#,
            &[],
        )
        .await;
        let mut cfg_job = Definition {
            name: "cfg-only".to_string(),
            kind: KIND_JOB.to_string(),
            source: SOURCE_CONFIG.to_string(),
            command: "true".to_string(),
            schedule: "@daily".to_string(),
            ..Default::default()
        };
        crate::config::validate_definition(&mut cfg_job, None).unwrap();
        env.store.sync_config_definitions(&[cfg_job]).unwrap();

        // TOML export excludes config-owned definitions.
        let (st, hdrs, toml_bytes) =
            call(&env.server, true, "GET", "/api/v1/export", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "application/toml");
        let toml_text = String::from_utf8(toml_bytes.to_vec()).unwrap();
        assert!(toml_text.contains("api-job"));
        assert!(!toml_text.contains("cfg-only"));

        // JSON export also excludes config-owned definitions.
        let (st, _, json_bytes) = call(
            &env.server,
            true,
            "GET",
            "/api/v1/export?format=json",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            parse_json(&json_bytes)["definitions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // Import preview + apply (with mismatch check)
        let bundle = "[[job]]\nname = \"imported-job\"\ncommand = \"echo imported\"\n";
        let preview_req = serde_json::json!({ "content": bundle }).to_string();
        let (st, _, prev_body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/import/preview",
            "",
            &preview_req,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let prev = parse_json(&prev_body);
        let hash = prev["content_hash"].as_str().unwrap().to_string();

        // Wrong hash -> 409 content_hash_mismatch
        let bad_apply = serde_json::json!({ "content": bundle, "hash": "0000" }).to_string();
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/import/apply",
            "",
            &bad_apply,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(parse_json(&body)["error"]["code"], "content_hash_mismatch");

        // Matching hash -> 200 applied: 1
        let good_apply = serde_json::json!({ "content": bundle, "hash": hash }).to_string();
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/import/apply",
            "",
            &good_apply,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["applied"], 1);

        let (st, _, _) = call(
            &env.server,
            true,
            "GET",
            "/api/v1/jobs/imported-job",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn base_path_security_headers_media_types_and_assets_gzip_etag() {
        let env = setup();

        // URL > 2048 -> 414 request_too_large
        let long_uri = format!("/api/v1/jobs/{}", "a".repeat(2050));
        let (st, hdrs, body) =
            call(&env.server, false, "GET", &long_uri, &env.token, "", &[]).await;
        assert_eq!(st, StatusCode::URI_TOO_LONG);
        assert_eq!(parse_json(&body)["error"]["code"], "request_too_large");
        assert_eq!(hdrs["x-content-type-options"], "nosniff");
        assert_eq!(hdrs["x-frame-options"], "DENY");
        assert_eq!(hdrs["referrer-policy"], "no-referrer");
        assert!(hdrs["content-security-policy"]
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'none'"));

        // Allow iframe removes X-Frame-Options and frame-ancestors
        env.server.set_allow_iframe(true);
        let (st, hdrs, _) = call(&env.server, false, "GET", "/healthz", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert!(hdrs.get("x-frame-options").is_none());
        assert!(!hdrs["content-security-policy"]
            .to_str()
            .unwrap()
            .contains("frame-ancestors"));
        env.server.set_allow_iframe(false);

        // MINICROND_BASE_PATH handling
        assert!(env.server.set_base_path("/bad/../path").is_err());
        env.server.set_base_path("/tools/minicrond/").unwrap();

        let (st, hdrs, _) = call(
            &env.server,
            false,
            "GET",
            "/tools/minicrond?x=1",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::MOVED_PERMANENTLY);
        assert_eq!(hdrs[LOCATION], "/tools/minicrond/?x=1");

        let (st, _, _) = call(&env.server, false, "GET", "/api/v1/daemon", &env.token, "", &[]).await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        let (st, hdrs, body) = call(
            &env.server,
            false,
            "GET",
            "/tools/minicrond/jobs",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "text/html; charset=utf-8");
        assert_eq!(hdrs["cache-control"], "no-cache");
        let html = String::from_utf8_lossy(&body);
        assert!(html.contains(r#"<base href="/tools/minicrond/" />"#));
        assert!(html.contains("src=\"assets/app-"));

        // Unknown /api/* under base path -> JSON 404
        let (st, hdrs, body) = call(
            &env.server,
            false,
            "GET",
            "/tools/minicrond/api/v1/missing",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(hdrs[CONTENT_TYPE], "application/json");
        assert_eq!(parse_json(&body)["error"]["code"], "not_found");

        // Wrong method on API route -> 405 still has allowed API Content-Type (text/plain)
        let (st, hdrs, _) = call(
            &env.server,
            false,
            "DELETE",
            "/tools/minicrond/api/v1/daemon",
            &env.token,
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
        assert!(hdrs[CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain"));

        // Embedded asset + gzip + 304 ETag under base path
        let asset_url = format!("/tools/minicrond/assets/{}", assets::APP_JS_NAME);
        let (st, hdrs, gz_body) = call(
            &env.server,
            false,
            "GET",
            &asset_url,
            "",
            "",
            &[("Accept-Encoding", "br, gzip")],
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hdrs[CONTENT_TYPE], "text/javascript; charset=utf-8");
        assert_eq!(hdrs["content-encoding"], "gzip");
        assert_eq!(hdrs["vary"], "Accept-Encoding");
        assert_eq!(hdrs["cache-control"], assets::ASSET_CACHE_CONTROL);
        let etag = hdrs["etag"].to_str().unwrap().to_string();
        assert!(etag.ends_with("-gzip\""));

        let mut dec = GzDecoder::new(&gz_body[..]);
        let mut plain = Vec::new();
        dec.read_to_end(&mut plain).unwrap();
        assert_eq!(plain, assets::APP_JS);

        let (st, _, empty_body) = call(
            &env.server,
            false,
            "GET",
            &asset_url,
            "",
            "",
            &[("Accept-Encoding", "gzip"), ("If-None-Match", &etag)],
        )
        .await;
        assert_eq!(st, StatusCode::NOT_MODIFIED);
        assert!(empty_body.is_empty());

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn unix_only_stale_socket_ro_fallback_and_daemon_diagnostics() {
        let env = setup();
        env.server.set_tcp_enabled(false);
        assert_eq!(env.server.initialize_token().unwrap(), "");

        // Neither TCP nor Unix -> fails
        assert!(env.server.start("", None).is_err());

        // Create a stale Unix socket (bind and drop without removing the file)
        let sock_path = env._dir.path().join("stale.sock");
        {
            let _stale = std_unix::UnixListener::bind(&sock_path).unwrap();
        }
        assert!(sock_path.exists());

        // Start in unix-only mode recovers stale socket cleanly even with bogus TCP bind
        env.server
            .start("not-a-valid-bind", Some(&sock_path))
            .expect("unix-only start must remove stale socket");

        // Daemon metadata omits token_fingerprint when TCP is disabled, reports live timezone,
        // and exposes all diagnostic sections.
        let (st, _, body) = call(&env.server, true, "GET", "/api/v1/daemon", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        let info = parse_json(&body);
        assert_eq!(info["tcp_enabled"], false);
        assert!(info.get("token_fingerprint").is_none());
        assert!(info.get("timezone").is_none());
        assert!(info["diagnostics"]["databases"]["metadata"]["writer"].is_object());
        assert!(info["diagnostics"]["log_storage"]["disk"].is_object());
        assert!(info["diagnostics"]["terminal_persistence"].is_object());
        assert!(info["diagnostics"]["execution_queue"].is_object());
        assert!(info["diagnostics"]["pending_retries"].is_object());
        assert!(info["diagnostics"]["finalizers"].is_object());
        assert!(info["diagnostics"]["run_history"].is_object());

        env.server.set_timezone("Asia/Ho_Chi_Minh".to_string());
        let (st, _, body) = call(&env.server, true, "GET", "/api/v1/daemon", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(parse_json(&body)["timezone"], "Asia/Ho_Chi_Minh");

        // Rotate token while TCP is disabled -> 404 not_available
        let (st, _, body) =
            call(&env.server, true, "POST", "/api/v1/token/rotate", "", "", &[]).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(parse_json(&body)["error"]["code"], "not_available");

        env.server.shutdown(Duration::from_secs(2)).await.unwrap();

        // Non-socket file at socket path is rejected cleanly
        let regular_file = env._dir.path().join("not-a-socket");
        std::fs::write(&regular_file, b"hello").unwrap();
        assert!(remove_stale_unix_socket(&regular_file).is_err());

        // ADR-16 read-only directory fallback: if non-root, chmod 0500 dir and verify TCP still starts
        if unsafe { libc::geteuid() } != 0 {
            let ro_dir = env._dir.path().join("ro-dir");
            std::fs::create_dir(&ro_dir).unwrap();
            std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
            let ro_sock = ro_dir.join("minicrond.sock");

            let env2 = setup();
            env2.server
                .start("127.0.0.1:0", Some(&ro_sock))
                .expect("RO socket dir must fall back to TCP only (ADR-16)");
            assert!(env2.server.tcp_addr().is_some());
            assert!(!ro_sock.exists());
            env2.server.shutdown(Duration::from_secs(2)).await.unwrap();
            env2.exec.shutdown(Duration::from_secs(2)).await.unwrap();

            let _ = std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o700));
        }

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn panic_recovery_reload_and_live_sse_tail_before_done() {
        let should_panic = Arc::new(AtomicBool::new(true));
        let sp = Arc::clone(&should_panic);
        let hooks = ServerHooks {
            reload: Some(Arc::new(move || {
                let sp = Arc::clone(&sp);
                Box::pin(async move {
                    if sp.load(Ordering::SeqCst) {
                        panic!("simulated handler panic");
                    }
                    Err("bad config".to_string())
                })
            })),
            ..Default::default()
        };
        let env = setup_with_hooks(hooks);
        env.server.stream_poll_ms.store(30, Ordering::Relaxed);

        // Panicking reload -> 500 internal_error with security headers
        let (st, hdrs, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/daemon/reload",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(parse_json(&body)["error"]["code"], "internal_error");
        assert_eq!(hdrs["x-content-type-options"], "nosniff");
        assert_eq!(hdrs["x-frame-options"], "DENY");

        // Reload validation failure -> 422 validation_failed
        should_panic.store(false, Ordering::SeqCst);
        let (st, _, body) = call(
            &env.server,
            true,
            "POST",
            "/api/v1/daemon/reload",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(parse_json(&body)["error"]["code"], "validation_failed");

        // Live SSE stream delivers initial line, backlog_done, live line, and done after close.
        call(
            &env.server,
            true,
            "POST",
            "/api/v1/jobs",
            "",
            r#"{"name":"live-job","command":"true"}"#,
            &[],
        )
        .await;
        let (def, hash) = env.store.definition("live-job").unwrap();
        let run_id = uuid::Uuid::now_v7().to_string();
        let run = crate::model::Run {
            id: run_id.clone(),
            definition_id: def.id,
            job: def.name.clone(),
            kind: KIND_JOB.to_string(),
            revision: def.revision,
            definition_hash: hash,
            status: "running".to_string(),
            trigger: "manual".to_string(),
            attempt: 1,
            queued_at: chrono::Utc::now(),
            ..Default::default()
        };
        env.store.create_run(&run).unwrap();
        let writer = env
            .logs
            .open(&run_id, "live-job", KIND_JOB, WriterOptions::default())
            .unwrap();
        writer.write(STDOUT, b"first live", 0).unwrap();

        let logs_bg = Arc::clone(&env.logs);
        let run_id_bg = run_id.clone();
        let writer_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            writer.write(STDOUT, b"second live", 0).unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
            logs_bg.close(&run_id_bg).unwrap();
        });

        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log/stream"),
            "",
            "",
            &[],
        )
        .await;
        writer_task.await.unwrap();
        assert_eq!(st, StatusCode::OK);
        let sse = String::from_utf8_lossy(&body);
        let pos_first = sse.find("id: 1\nevent: line\n").expect("first line");
        let pos_backlog = sse.find("event: backlog_done\n").expect("backlog_done");
        let pos_second = sse.find("id: 2\nevent: line\n").expect("second line");
        let pos_done = sse.find("event: done\n").expect("done");
        assert!(pos_first < pos_backlog);
        assert!(pos_backlog < pos_second);
        assert!(pos_second < pos_done);

        // Stream capacity saturation (64 slots) -> 503 stream_capacity
        let held = Arc::clone(&env.server.stream_slots)
            .acquire_many_owned(64)
            .await
            .unwrap();
        let (st, _, body) = call(
            &env.server,
            true,
            "GET",
            &format!("/api/v1/runs/{run_id}/log/stream"),
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(parse_json(&body)["error"]["code"], "stream_capacity");
        drop(held);

        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    /// Sends one request on the Unix socket and hangs up without reading the
    /// response, while `minicrond.db` is locked so the request cannot finish.
    /// Returns once the lock is released again.
    async fn request_then_hang_up(env: &TestEnv, sock: &std::path::Path, raw: &str) {
        let lock = rusqlite::Connection::open(env._dir.path().join("minicrond.db")).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        let mut stream = UnixStream::connect(sock).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(stream);
        tokio::time::sleep(Duration::from_millis(200)).await;
        lock.execute_batch("ROLLBACK").unwrap();
    }

    async fn eventually(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..150 {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        pred()
    }

    /// Hyper drops a handler when its client disconnects. An edit that commits
    /// must still reach the scheduler, or a saved job never fires (and a
    /// deleted one keeps firing) until the next reload.
    #[tokio::test]
    async fn edit_is_reconciled_after_client_disconnect() {
        let reconciles = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&reconciles);
        let env = setup_with_hooks(ServerHooks {
            reconcile: Some(Arc::new(move || {
                let count = Arc::clone(&count);
                Box::pin(async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            })),
            ..Default::default()
        });
        env.server.set_ready(true);
        let sock = env._dir.path().join("minicrond.sock");
        env.server.start("127.0.0.1:0", Some(&sock)).expect("start");

        let body = r#"{"kind":"job","command":"true","schedule":"* * * * *"}"#;
        let raw = format!(
            "PUT /api/v1/jobs/gone HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        request_then_hang_up(&env, &sock, &raw).await;

        assert!(
            eventually(|| env.store.definition("gone").is_ok()).await,
            "definition was not committed"
        );
        assert!(
            eventually(|| reconciles.load(Ordering::SeqCst) == 1).await,
            "committed edit was never reconciled"
        );

        env.server.shutdown(Duration::from_secs(2)).await.unwrap();
        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    /// A run whose row was committed must be launched even if the client that
    /// triggered it is gone; otherwise it stays `pending` and its idempotency
    /// key answers for a run that never happened.
    #[tokio::test]
    async fn triggered_run_is_launched_after_client_disconnect() {
        let env = setup();
        env.server.set_ready(true);
        let sock = env._dir.path().join("minicrond.sock");
        env.server.start("127.0.0.1:0", Some(&sock)).expect("start");
        let (st, _, body) = call(
            &env.server,
            true,
            "PUT",
            "/api/v1/jobs/fire",
            "",
            r#"{"kind":"job","command":"true"}"#,
            &[],
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&body));

        request_then_hang_up(
            &env,
            &sock,
            "POST /api/v1/jobs/fire/trigger HTTP/1.1\r\nHost: localhost\r\nIdempotency-Key: k1\r\nContent-Length: 0\r\n\r\n",
        )
        .await;

        assert!(
            eventually(|| env
                .store
                .runs("fire", 5)
                .is_ok_and(|runs| runs.len() == 1 && runs[0].status == "succeeded"))
            .await,
            "run was not launched: {:?}",
            env.store.runs("fire", 5)
        );

        env.server.shutdown(Duration::from_secs(2)).await.unwrap();
        env.exec.shutdown(Duration::from_secs(2)).await.unwrap();
    }

    /// Replacing a worker waits for the old process, which may take longer than
    /// any fixed bound. Giving up in the middle would leave the worker stopped.
    #[tokio::test(start_paused = true)]
    async fn slow_reconcile_is_never_abandoned() {
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let (s, f) = (Arc::clone(&started), Arc::clone(&finished));
        let env = setup_with_hooks(ServerHooks {
            reconcile: Some(Arc::new(move || {
                let (s, f) = (Arc::clone(&s), Arc::clone(&f));
                Box::pin(async move {
                    s.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(90)).await;
                    f.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            })),
            ..Default::default()
        });
        handlers::reconcile_committed(Arc::clone(&env.server))
            .await
            .expect("reconcile");
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(finished.load(Ordering::SeqCst), 1);
    }

    fn finished_run_with_log(env: &TestEnv, lines: usize) -> String {
        let def = Definition {
            name: "big".into(),
            kind: KIND_JOB.into(),
            command: "true".into(),
            ..Default::default()
        };
        let def = env.store.create_definition(def, "test").unwrap();
        let run_id = uuid::Uuid::now_v7().to_string();
        env.store
            .create_run(&crate::model::Run {
                id: run_id.clone(),
                definition_id: def.id,
                job: def.name,
                kind: KIND_JOB.into(),
                status: "succeeded".into(),
                trigger: "manual".into(),
                attempt: 1,
                queued_at: chrono::Utc::now(),
                ..Default::default()
            })
            .unwrap();
        let writer = env
            .logs
            .open(&run_id, "big", KIND_JOB, WriterOptions::default())
            .unwrap();
        for _ in 0..lines {
            writer.write(STDOUT, &[b'x'; 200], 0).unwrap();
        }
        env.logs.close(&run_id).unwrap();
        run_id
    }

    /// A client that stops reading holds a read slot only for a while.
    #[tokio::test(start_paused = true)]
    async fn stalled_readers_are_disconnected() {
        let env = setup();
        env.logs.io().hold_paused_clock();
        env.server.set_ready(true);
        let run_id = finished_run_with_log(&env, 5000);
        let mut clients = Vec::new();
        let mut conns = Vec::new();
        for _ in 0..3 {
            let (mut client, server_io) = tokio::io::duplex(1024);
            conns.push(tokio::spawn(serve_http1_connection(
                Arc::clone(&env.server),
                TokioIo::new(server_io),
                true,
                CancellationToken::new(),
            )));
            let req = format!("GET /api/v1/runs/{run_id}/log/raw HTTP/1.1\r\nHost: x\r\n\r\n");
            client.write_all(req.as_bytes()).await.unwrap();
            clients.push(client);
        }
        for conn in conns {
            tokio::time::timeout(Duration::from_secs(120), conn)
                .await
                .expect("a stalled client is still connected")
                .unwrap();
        }
        let path = format!("/api/v1/runs/{run_id}/log/raw");
        let (st, _, body) = call(&env.server, true, "GET", &path, "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body.len(), 5000 * 201);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_reader_gets_the_whole_log() {
        let env = setup();
        env.logs.io().hold_paused_clock();
        env.server.set_ready(true);
        let run_id = finished_run_with_log(&env, 200);
        let (mut client, server_io) = tokio::io::duplex(1024);
        tokio::spawn(serve_http1_connection(
            Arc::clone(&env.server),
            TokioIo::new(server_io),
            true,
            CancellationToken::new(),
        ));
        let req = format!(
            "GET /api/v1/runs/{run_id}/log/raw HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
        );
        client.write_all(req.as_bytes()).await.unwrap();
        let (mut got, mut buf) = (Vec::new(), [0u8; 1024]);
        loop {
            tokio::time::sleep(Duration::from_secs(20)).await;
            let n = client.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        let head = got.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        assert_eq!(got[head..].iter().filter(|&&b| b == b'x').count(), 200 * 200);
    }

    #[tokio::test(start_paused = true)]
    async fn unfinished_request_body_times_out() {
        let env = setup();
        env.server.set_ready(true);
        let (mut client, server_io) = tokio::io::duplex(4096);
        tokio::spawn(serve_http1_connection(
            Arc::clone(&env.server),
            TokioIo::new(server_io),
            true,
            CancellationToken::new(),
        ));
        client
            .write_all(b"POST /api/v1/jobs HTTP/1.1\r\nHost: x\r\nContent-Length: 500\r\n\r\n{")
            .await
            .unwrap();
        let mut resp = Vec::new();
        tokio::time::timeout(Duration::from_secs(60), client.read_to_end(&mut resp))
            .await
            .expect("no answer")
            .unwrap();
        let resp = String::from_utf8_lossy(&resp);
        assert!(resp.starts_with("HTTP/1.1 422"), "resp={resp}");
    }

    /// A key that cannot be used must not turn into "no key": the caller relies
    /// on it to run the job once.
    #[tokio::test]
    async fn non_ascii_idempotency_key_is_honored() {
        let env = setup();
        env.server.set_ready(true);
        let job = r#"{"name":"once","command":"true"}"#;
        call(&env.server, true, "POST", "/api/v1/jobs", "", job, &[]).await;
        let trigger = |key: &[u8]| {
            let req = Request::builder()
                .method("POST")
                .uri("/api/v1/jobs/once/trigger")
                .header("Idempotency-Key", HeaderValue::from_bytes(key).unwrap())
                .body(Body::empty())
                .unwrap();
            let server = Arc::clone(&env.server);
            async move {
                let resp = server.handle_request(req, true).await;
                let status = resp.status();
                let body = resp.into_body().collect().await.unwrap().to_bytes();
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                (status, json)
            }
        };
        let (_, first) = trigger("kéy".as_bytes()).await;
        let (_, again) = trigger("kéy".as_bytes()).await;
        assert!(first["run_id"].is_string(), "first={first}");
        assert_eq!(first["run_id"], again["run_id"]);
        let (st, body) = trigger(b"k\xe9y").await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "body={body}");
        env.exec.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn healthz_fast_path_respects_base_path_and_security_headers() {
        let env = setup();
        let (st, hdrs, body) = call(&env.server, false, "GET", "/healthz", "", "", &[]).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(&body[..], b"ok\n");
        assert_eq!(
            hdrs.get("x-content-type-options").and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert_eq!(
            hdrs.get("x-frame-options").and_then(|v| v.to_str().ok()),
            Some("DENY")
        );

        // Under MINICROND_BASE_PATH, `/healthz` returns 404 and `<base>/healthz` returns 200.
        env.server.set_base_path("/apps/demo/scheduler").unwrap();
        let (st_miss, _, _) = call(&env.server, false, "GET", "/healthz", "", "", &[]).await;
        assert_eq!(st_miss, StatusCode::NOT_FOUND);
        let (st_hit, hdrs_hit, body_hit) = call(
            &env.server,
            false,
            "GET",
            "/apps/demo/scheduler/healthz",
            "",
            "",
            &[],
        )
        .await;
        assert_eq!(st_hit, StatusCode::OK);
        assert_eq!(&body_hit[..], b"ok\n");
        assert_eq!(
            hdrs_hit.get("x-content-type-options").and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );

        env.exec.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
