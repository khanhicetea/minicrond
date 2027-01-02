//! Metadata store backed by SQLite (`minicrond.db`).
//!
//! Ported from Go's `internal/store/` (`store.go`, `relaxed.go`, `queue.go`,
//! `alert_channels.go`, `alerts.go`, `worker_state.go`).
//!
//! Preserves all SQLite schema definitions, indexes, constraints, ADR-9/25
//! durable execution queue semantics, ADR-13 alert channel & delivery
//! observations, ADR-14 worker exhaustion persistence, ADR-16 read-only
//! fallback & constraint/storage error separation, ADR-18 relaxed commits,
//! and ADR-23 deferred history sync.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use parking_lot::{Condvar, Mutex};
use rusqlite::{params, params_from_iter, Connection, OptionalExtension, Row, Statement, Transaction};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::model::{
    canonical_definition, to_go_json_string, AlertChannel, Definition, InvalidAlertChannelError,
    ResourceUsage, Run, WorkerExhaustion, MAX_ALERT_CHANNELS, SOURCE_CONFIG,
};
use crate::profile::Profile;
use crate::sqlite::{
    self, begin_immediate, PoolStats, ReaderPool, SqliteError, SyncMode, WriterPool,
    METADATA_APP_ID, SCHEMA_VERSION as SQLITE_SCHEMA_VERSION,
};
use crate::{log_error, log_info, log_warn};

/// SQLite `application_id` stored in the header of `minicrond.db` (`"MCRN"`).
pub const APPLICATION_ID: u32 = METADATA_APP_ID;

/// Current metadata schema version (`PRAGMA user_version`).
pub const SCHEMA_VERSION: i32 = SQLITE_SCHEMA_VERSION;

/// How long a relaxed history commit may stay unsynced before a single
/// `synchronous=FULL` commit makes all prior WAL frames durable (ADR-23).
const HISTORY_SYNC_INTERVAL: Duration = Duration::from_secs(2);

/// How long an idle `"minicrond-meta-writer"` thread waits after draining all
/// queued writes and flushing deferred history before returning its connection
/// to [`WriterPool`] and exiting (zero idle CPU, wakeups, and threads).
const META_WRITER_IDLE_EXIT: Duration = Duration::from_secs(5);

/// Maximum number of pending async commands queued for `"minicrond-meta-writer"`
/// before rejecting new submissions as storage-unavailable (ADR-16 bounded
/// memory).
const MAX_META_QUEUE: usize = 4096;

/// Maximum number of contiguous ready relaxed writes combined into one
/// opportunistic `BEGIN IMMEDIATE ... COMMIT` group commit.
const MAX_META_BATCH: usize = 64;

/// Environment variable selecting the history durability mode at store open.
/// Only `"commit"` is recognized (disables deferred sync for `create_run` and
/// `finish_run_with_usage`).
const HISTORY_SYNC_ENV: &str = "MINICROND_HISTORY_SYNC";

/// SQL statement that forces SQLite to write a WAL page and fsync it under
/// `synchronous=FULL`.
const HISTORY_SYNC_SQL: &str = "INSERT INTO meta(key,value) VALUES('history_synced_us',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value";

/// Key prefix in `meta` for durable worker exhaustion records (ADR-14).
const WORKER_STATE_PREFIX: &str = "worker_exhaustion:";

/// Approximates the fixed part of one persisted `exec_queue` item.
const QUEUE_PAYLOAD_OVERHEAD: usize = 128;

const CREATE_RUN_SQL: &str = "INSERT INTO runs(run_id,definition_id,job,kind,revision,definition_hash,status,end_reason,trigger,attempt,parent_run_id,scheduled_for_us,missed_count,boot_id,queued_us,ended_us,log_ref) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

const START_RUN_SQL: &str = "UPDATE runs SET status='running',pid=?,pgid=?,process_start_id=?,started_us=? WHERE run_id=? AND status='pending'";

const FINISH_RUN_SQL: &str = "UPDATE runs SET status=?,end_reason=?,exit_code=?,signal=?,ended_us=?,log_bytes=?,log_truncated=?,user_cpu_us=?,system_cpu_us=?,peak_rss_bytes=? WHERE run_id=? AND (status IN ('pending','running') OR status=?)";

const SET_SCHEDULE_STATE_SQL: &str = "INSERT INTO schedule_state(definition_id,schedule_hash,anchor_us,last_fire_us,next_fire_us) VALUES(?,?,?,?,?) ON CONFLICT(definition_id) DO UPDATE SET schedule_hash=excluded.schedule_hash,anchor_us=excluded.anchor_us,last_fire_us=excluded.last_fire_us,next_fire_us=excluded.next_fire_us";

const RECORD_ALERT_SQL: &str = "INSERT INTO alert_deliveries(run_id,channel,status,attempts,last_error,updated_us) VALUES(?,?,?,?,?,?)
\tON CONFLICT(run_id,channel) DO UPDATE SET status=excluded.status,attempts=excluded.attempts,last_error=excluded.last_error,updated_us=excluded.updated_us
\tWHERE excluded.updated_us >= alert_deliveries.updated_us";

const SELECT_RUN_COLUMNS: &str = "SELECT run_id,definition_id,job,kind,revision,definition_hash,status,COALESCE(end_reason,''),trigger,attempt,COALESCE(parent_run_id,''),scheduled_for_us,missed_count,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,''),exit_code,COALESCE(signal,''),queued_us,started_us,ended_us,COALESCE(log_ref,''),log_bytes,log_truncated,user_cpu_us,system_cpu_us,peak_rss_bytes FROM runs";

const SCHEMA: &str = r#"
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE definitions (
 definition_id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE,
 kind TEXT NOT NULL CHECK(kind IN ('job','worker')), spec TEXT NOT NULL,
 spec_hash TEXT NOT NULL, revision INTEGER NOT NULL,
 enabled INTEGER NOT NULL, source TEXT NOT NULL DEFAULT '', created_us INTEGER NOT NULL, updated_us INTEGER NOT NULL,
 deleted_us INTEGER
);
CREATE TABLE definition_revisions (
 definition_id INTEGER NOT NULL REFERENCES definitions(definition_id), revision INTEGER NOT NULL,
 spec TEXT NOT NULL, spec_hash TEXT NOT NULL, actor TEXT NOT NULL, at_us INTEGER NOT NULL,
 PRIMARY KEY(definition_id, revision)
);
-- Nullable resource counters distinguish unavailable accounting from measured zero.
CREATE TABLE runs (
 run_id TEXT PRIMARY KEY, definition_id INTEGER NOT NULL REFERENCES definitions(definition_id),
 job TEXT NOT NULL, kind TEXT NOT NULL, revision INTEGER NOT NULL, definition_hash TEXT NOT NULL,
 status TEXT NOT NULL, end_reason TEXT, trigger TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
 parent_run_id TEXT,
 scheduled_for_us INTEGER, missed_count INTEGER NOT NULL DEFAULT 0, boot_id TEXT,
 pid INTEGER, pgid INTEGER, process_start_id TEXT, exit_code INTEGER, signal TEXT,
 queued_us INTEGER NOT NULL, started_us INTEGER, ended_us INTEGER, log_ref TEXT,
 log_bytes INTEGER NOT NULL DEFAULT 0, log_truncated INTEGER NOT NULL DEFAULT 0,
 user_cpu_us INTEGER, system_cpu_us INTEGER, peak_rss_bytes INTEGER
);
CREATE INDEX idx_runs_job_time ON runs(job, queued_us DESC);
CREATE INDEX idx_runs_time ON runs(queued_us DESC);
CREATE INDEX idx_runs_end_time ON runs(ended_us DESC);
CREATE INDEX idx_runs_retention ON runs(definition_id, COALESCE(ended_us,queued_us) DESC, run_id DESC) WHERE status IN ('succeeded','failed','timeout','stopped','interrupted','skipped','missed');
CREATE INDEX idx_runs_active ON runs(status) WHERE status IN ('queued','pending','running');
CREATE UNIQUE INDEX idx_runs_schedule_occurrence ON runs(definition_id, scheduled_for_us) WHERE trigger='schedule' AND scheduled_for_us IS NOT NULL;
CREATE TABLE schedule_state (
 definition_id INTEGER PRIMARY KEY REFERENCES definitions(definition_id), schedule_hash TEXT NOT NULL,
 anchor_us INTEGER NOT NULL, last_fire_us INTEGER, next_fire_us INTEGER
);
CREATE TABLE audit (id INTEGER PRIMARY KEY, at_us INTEGER NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL, before TEXT, after TEXT);
CREATE TABLE idempotency (principal TEXT NOT NULL, operation TEXT NOT NULL, key TEXT NOT NULL, request_hash TEXT NOT NULL, run_id TEXT NOT NULL, created_us INTEGER NOT NULL, PRIMARY KEY(principal,operation,key));
CREATE INDEX idx_idempotency_run_time ON idempotency(run_id,created_us);
CREATE TABLE alert_deliveries (run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE, channel TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, updated_us INTEGER NOT NULL, PRIMARY KEY(run_id,channel));
CREATE INDEX idx_alert_deliveries_status ON alert_deliveries(status,updated_us);
-- The durable execution queue (ADR-9). Each row belongs to a run in status
-- 'queued'; both are written and removed in one transaction.
CREATE TABLE exec_queue (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 run_id TEXT NOT NULL UNIQUE REFERENCES runs(run_id) ON DELETE CASCADE,
 definition_id INTEGER NOT NULL, enqueued_us INTEGER NOT NULL, expires_us INTEGER NOT NULL,
 payload_bytes INTEGER NOT NULL
);
CREATE INDEX idx_exec_queue_definition ON exec_queue(definition_id, seq);
CREATE INDEX idx_exec_queue_expiry ON exec_queue(expires_us);
CREATE TABLE alert_channels (
 name TEXT PRIMARY KEY, type TEXT NOT NULL, bot_token TEXT NOT NULL,
 chat_id TEXT NOT NULL, disable_notification INTEGER NOT NULL,
 batch_window INTEGER NOT NULL,
 notify_on TEXT NOT NULL DEFAULT 'failed,timeout,exhausted'
);"#;

/// Errors returned by [`Store`] operations.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("not found")]
    NotFound,
    #[error("revision conflict")]
    RevisionConflict,
    #[error("config-owned definition is read-only")]
    ReadOnly,
    #[error("idempotency key reused with different request")]
    IdempotencyConflict,
    #[error("active idempotency key already exists")]
    IdempotencyKeyExists,
    #[error("invalid state transition")]
    InvalidTransition,
    #[error("execution queue is full")]
    QueueFull,
    #[error("definition already has a queued run")]
    QueueDuplicate,
    #[error("alert channel limit reached")]
    AlertChannelLimit,
    #[error("alert channel is referenced by definitions")]
    AlertChannelReferenced,
    #[error("unknown or duplicate alert channel: {0}")]
    UnknownAlertChannel(String),
    #[error("unsupported schema: {0}")]
    UnsupportedSchema(String),
    #[error("{0}")]
    InvalidInput(String),
    #[error(transparent)]
    Sqlite(SqliteError),
    #[error(transparent)]
    Rusqlite(rusqlite::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl From<SqliteError> for StoreError {
    fn from(err: SqliteError) -> Self {
        match err {
            SqliteError::UnsupportedSchema(msg) => StoreError::UnsupportedSchema(msg),
            SqliteError::Rusqlite(rusqlite::Error::QueryReturnedNoRows) => StoreError::NotFound,
            other => StoreError::Sqlite(other),
        }
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        match err {
            rusqlite::Error::QueryReturnedNoRows => StoreError::NotFound,
            other => StoreError::Rusqlite(other),
        }
    }
}

impl From<InvalidAlertChannelError> for StoreError {
    fn from(err: InvalidAlertChannelError) -> Self {
        StoreError::InvalidInput(err.to_string())
    }
}

impl StoreError {
    /// Reports whether this error is an SQLite constraint violation
    /// (`SQLITE_CONSTRAINT`), such as an already-recorded scheduled occurrence
    /// or foreign-key violation.
    pub fn is_constraint_error(&self) -> bool {
        match self {
            StoreError::Rusqlite(e) => sqlite::is_constraint(e),
            StoreError::Sqlite(SqliteError::Rusqlite(e)) => sqlite::is_constraint(e),
            _ => false,
        }
    }

    /// Reports whether this error indicates unavailable metadata storage (full,
    /// read-only volume, locked/busy, I/O error, closed) rather than a logic
    /// refusal or constraint violation (ADR-16).
    pub fn is_storage_unavailable(&self) -> bool {
        match self {
            StoreError::Rusqlite(e) => !sqlite::is_constraint(e),
            StoreError::Sqlite(SqliteError::Rusqlite(e)) => !sqlite::is_constraint(e),
            StoreError::Sqlite(SqliteError::UnsupportedSchema(_)) => false,
            StoreError::Sqlite(_) | StoreError::Io(_) => true,
            StoreError::NotFound
            | StoreError::RevisionConflict
            | StoreError::ReadOnly
            | StoreError::IdempotencyConflict
            | StoreError::IdempotencyKeyExists
            | StoreError::InvalidTransition
            | StoreError::QueueFull
            | StoreError::QueueDuplicate
            | StoreError::AlertChannelLimit
            | StoreError::AlertChannelReferenced
            | StoreError::UnknownAlertChannel(_)
            | StoreError::UnsupportedSchema(_)
            | StoreError::InvalidInput(_)
            | StoreError::Json(_) => false,
        }
    }
}

/// Snapshot of deferred history sync counters and state (ADR-23).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct HistorySyncStats {
    pub deferred: bool,
    pub dirty: bool,
    pub armed: bool,
    pub relaxed_writes: u64,
    pub syncs: u64,
    pub failures: u64,
}

/// Aggregated run metrics for a time window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMetrics {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub active: usize,
    pub queued: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p50_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p95_ms: Option<i64>,
    pub jobs: Vec<RunJobMetrics>,
    pub buckets: Vec<RunMetricBucket>,
}

/// Per-job run metrics within [`RunMetrics`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunJobMetrics {
    pub name: String,
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub active: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p50_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p95_ms: Option<i64>,
}

/// One time bucket within [`RunMetrics`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMetricBucket {
    pub success: usize,
    pub failure: usize,
    pub active: usize,
    pub queued: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p50_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_p95_ms: Option<i64>,
}

/// Limits enforced atomically inside [`Store::enqueue_run`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueLimits {
    pub max_items: usize,
    pub max_per_job: usize,
    pub max_bytes: i64,
    pub max_age: Duration,
}

/// Replay key reserved together with a queued run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Idempotency {
    pub principal: String,
    pub operation: String,
    pub key: String,
    pub request_hash: String,
}

/// Summary of the durable execution queue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub depth: usize,
    pub bytes: i64,
    /// Enqueue timestamp (microseconds since Unix epoch) of the oldest item, or
    /// `0` when empty.
    pub oldest_us: i64,
}

/// Scheduling view of a queued run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueItem {
    pub seq: i64,
    pub run_id: String,
    pub definition_id: i64,
    pub expires_us: i64,
}

/// Observation of best-effort alert delivery, not a durable work item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertDelivery {
    pub channel: String,
    pub status: String,
    pub attempts: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_error: String,
    #[serde(with = "crate::model::rfc3339_nano")]
    pub updated_at: DateTime<Utc>,
}

/// One alert delivery observation for [`Store::record_alerts`] and
/// [`Store::record_alerts_for_stored_runs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertUpdate {
    pub run_id: String,
    pub channel: String,
    pub status: String,
    pub attempts: i32,
    pub last_error: String,
    /// When the change was observed; `None` means now.
    pub at: Option<DateTime<Utc>>,
}

impl AlertUpdate {
    fn stamp(&self, now_us: i64) -> i64 {
        match self.at {
            Some(at) => at.timestamp_micros(),
            None => now_us,
        }
    }
}

/// Persisted schedule state for a definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleState {
    pub anchor: DateTime<Utc>,
    pub last_fire: Option<DateTime<Utc>>,
    pub next_fire: Option<DateTime<Utc>>,
    pub schedule_hash: String,
}

/// Run eligible for retention deletion and its position in the stable
/// newest-first ordering used to resume a sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionCandidate {
    pub id: String,
    pub sort_us: i64,
}

/// Accounted payload size of a queued run: its identity strings plus a fixed
/// row overhead. The queue never stores a definition snapshot.
pub fn queue_payload_bytes(r: &Run, idem: Option<&Idempotency>) -> i64 {
    let mut n = QUEUE_PAYLOAD_OVERHEAD
        + r.id.len()
        + r.job.len()
        + r.definition_hash.len()
        + r.parent_run_id.len()
        + r.trigger.len()
        + r.boot_id.len();
    if let Some(idem) = idem {
        n += idem.principal.len()
            + idem.operation.len()
            + idem.key.len()
            + idem.request_hash.len();
    }
    n as i64
}

enum Backend {
    ReadWrite {
        writer: Arc<WriterPool>,
        reader: ReaderPool,
        meta: Arc<MetaWriter>,
    },
    ReadOnly {
        reader: ReaderPool,
    },
}

impl Backend {
    fn with_writer<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        match self {
            Backend::ReadWrite { meta, .. } => meta.with_writer(f),
            Backend::ReadOnly { reader } => {
                let mut guard = reader.get()?;
                f(&mut guard)
            }
        }
    }

    fn with_writer_discard_on_bad<T>(
        &self,
        f: impl FnOnce(&mut Connection, &mut bool) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        match self {
            Backend::ReadWrite { meta, .. } => meta.with_writer_discard_on_bad(f),
            Backend::ReadOnly { reader } => {
                let mut guard = reader.get()?;
                let mut discard = false;
                f(&mut guard, &mut discard)
            }
        }
    }

    fn with_reader<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        match self {
            Backend::ReadWrite { reader, .. } => reader.with_conn(f),
            Backend::ReadOnly { reader } => reader.with_conn(f),
        }
    }

    fn pool_stats(&self) -> (PoolStats, PoolStats) {
        match self {
            Backend::ReadWrite { writer, reader, .. } => (writer.stats(), reader.stats()),
            Backend::ReadOnly { reader } => (reader.stats(), reader.stats()),
        }
    }

    fn history_sync_stats(&self) -> HistorySyncStats {
        match self {
            Backend::ReadWrite { meta, .. } => meta.history_stats(),
            Backend::ReadOnly { .. } => HistorySyncStats::default(),
        }
    }

    fn is_deferred(&self) -> bool {
        match self {
            Backend::ReadWrite { meta, .. } => meta.deferred,
            Backend::ReadOnly { .. } => false,
        }
    }

    fn mark_history_dirty(&self) {
        if let Backend::ReadWrite { meta, .. } = self {
            meta.mark_dirty();
        }
    }

    fn record_relaxed_history_write(&self) {
        if let Backend::ReadWrite { meta, .. } = self {
            meta.mu.lock().relaxed_writes += 1;
        }
    }

    fn submit(&self, kind: MetaCmdKind) -> oneshot::Receiver<Result<(), StoreError>> {
        match self {
            Backend::ReadWrite { meta, .. } => meta.submit(kind),
            Backend::ReadOnly { .. } => {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Err(readonly_storage_error()));
                rx
            }
        }
    }

    fn close(&self) -> Result<(), StoreError> {
        match self {
            Backend::ReadWrite {
                writer,
                reader,
                meta,
            } => {
                let sync_res = meta.close();
                reader.close();
                writer.close();
                sync_res
            }
            Backend::ReadOnly { reader } => {
                reader.close();
                Ok(())
            }
        }
    }

    fn shrink_idle(&self) {
        match self {
            Backend::ReadWrite { writer, reader, .. } => {
                reader.close_idle();
                writer.shrink_memory();
            }
            Backend::ReadOnly { reader } => {
                reader.close_idle();
            }
        }
    }
}

/// Returns the storage-unavailable error used when an async write targets a
/// read-only metadata database (`Backend::ReadOnly`, ADR-16). Distinct from
/// [`StoreError::ReadOnly`], which denotes a config-owned definition refusal.
fn readonly_storage_error() -> StoreError {
    StoreError::Sqlite(SqliteError::Other(
        "attempt to write a readonly database".to_string(),
    ))
}

/// Duplicates a batch-aborting [`StoreError`] for sibling commands in a rolled-
/// back group commit while preserving `is_storage_unavailable()` semantics.
fn duplicate_batch_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::Sqlite(SqliteError::Closed) => StoreError::Sqlite(SqliteError::Closed),
        StoreError::Sqlite(SqliteError::UnsupportedSchema(m)) => {
            StoreError::UnsupportedSchema(m.clone())
        }
        StoreError::InvalidTransition => StoreError::InvalidTransition,
        StoreError::ReadOnly => StoreError::ReadOnly,
        StoreError::NotFound => StoreError::NotFound,
        other => StoreError::Sqlite(SqliteError::Other(other.to_string())),
    }
}

enum MetaCmdKind {
    CreateRun {
        run: Arc<Run>,
        synced: bool,
    },
    StartRun {
        id: String,
        pid: i32,
        pgid: i32,
        start_id: String,
        at_us: i64,
    },
    FinishRun {
        id: String,
        status: String,
        reason: String,
        code: Option<i32>,
        signal: String,
        at_us: i64,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
        synced: bool,
    },
    SetScheduleState {
        definition_id: i64,
        hash: String,
        anchor_us: i64,
        last_us: Option<i64>,
        next_us: Option<i64>,
    },
}

impl MetaCmdKind {
    fn is_relaxed(&self, deferred: bool, sync_full: bool) -> bool {
        match self {
            MetaCmdKind::StartRun { .. } | MetaCmdKind::SetScheduleState { .. } => true,
            MetaCmdKind::CreateRun { synced, .. } | MetaCmdKind::FinishRun { synced, .. } => {
                !synced && (deferred || !sync_full)
            }
        }
    }

    fn is_history_write(&self) -> bool {
        matches!(
            self,
            MetaCmdKind::CreateRun { .. } | MetaCmdKind::FinishRun { .. }
        )
    }
}

struct MetaCmd {
    kind: MetaCmdKind,
    reply: oneshot::Sender<Result<(), StoreError>>,
}

/// Coordinates exclusive handoff of the single writer `Connection` between the
/// lazy `"minicrond-meta-writer"` actor and cold synchronous `with_writer`
/// callers.
enum BorrowHandoff {
    /// Normal running state: the actor owns the connection on its stack.
    ActorOwned,
    /// The actor has dropped its stack statements, restored `SyncMode::Full`
    /// (when configured), and yielded ownership for waiting borrowers.
    Available(Option<Connection>),
    /// A cold caller currently owns the borrowed connection outside `mu`.
    BorrowerActive,
}

struct MetaWriterState {
    queue: VecDeque<MetaCmd>,
    thread_running: bool,
    join_handle: Option<JoinHandle<()>>,
    closing: bool,
    closed: bool,
    /// Number of cold `with_writer` callers currently using `WriterPool`
    /// directly while `thread_running == false`. A freshly spawned actor waits
    /// until this reaches 0 before checking out the connection.
    direct_users: usize,
    /// Number of cold `with_writer` callers waiting for or holding the
    /// borrowed connection while `thread_running == true`.
    borrow_waiters: usize,
    handoff: BorrowHandoff,
    close_sync_result: Option<Result<(), StoreError>>,

    // ADR-23 deferred history sync state.
    dirty: bool,
    sync_deadline: Option<Instant>,
    failing: bool,
    interval: Duration,
    idle_timeout: Duration,
    relaxed_writes: u64,
    syncs: u64,
    failures: u64,
}

/// Unified lazy, idle-exiting metadata writer actor (`"minicrond-meta-writer"`)
/// combining hot-path async run/schedule writes (zero-delay opportunistic group
/// commit, connection-level `PRAGMA synchronous` tracking, stack-owned prepared
/// statements) with ADR-23 deferred history sync in at most one background
/// thread (zero threads when idle).
///
/// Lock hierarchy (strictly acyclic): `close_mu -> mu -> writer.mu`.
struct MetaWriter {
    writer: Arc<WriterPool>,
    profile: Profile,
    sync_full: bool,
    deferred: bool,
    /// Serializes concurrent `close()` calls so only one caller joins the actor
    /// and executes any fallback final sync.
    close_mu: Mutex<()>,
    mu: Mutex<MetaWriterState>,
    /// Wakes the actor thread (new work, borrow return, direct user exit, close).
    cond: Condvar,
    /// Wakes cold `with_writer` callers waiting for connection handoff.
    borrow_cond: Condvar,
}

impl MetaWriter {
    fn new(
        writer: Arc<WriterPool>,
        profile: Profile,
        sync_full: bool,
        env_override: Option<&str>,
    ) -> Self {
        let mut deferred = sync_full;
        if let Some(v) = env_override {
            if !v.is_empty() {
                if v == "commit" {
                    deferred = false;
                } else {
                    log_warn!(
                        "ignoring unknown MINICROND_HISTORY_SYNC value; only \"commit\" is recognized",
                        "value" => v,
                    );
                }
            }
        }
        Self {
            writer,
            profile,
            sync_full,
            deferred,
            close_mu: Mutex::new(()),
            mu: Mutex::new(MetaWriterState {
                queue: VecDeque::new(),
                thread_running: false,
                join_handle: None,
                closing: false,
                closed: false,
                direct_users: 0,
                borrow_waiters: 0,
                handoff: BorrowHandoff::ActorOwned,
                close_sync_result: None,
                dirty: false,
                sync_deadline: None,
                failing: false,
                interval: HISTORY_SYNC_INTERVAL,
                idle_timeout: META_WRITER_IDLE_EXIT,
                relaxed_writes: 0,
                syncs: 0,
                failures: 0,
            }),
            cond: Condvar::new(),
            borrow_cond: Condvar::new(),
        }
    }

    fn spawn_actor_locked(self: &Arc<Self>, st: &mut MetaWriterState) -> io::Result<()> {
        let prev_handle = st.join_handle.take();
        st.thread_running = true;
        let bg_meta = Arc::clone(self);
        match thread::Builder::new()
            .name("minicrond-meta-writer".to_string())
            .stack_size(self.profile.thread_stack_size())
            .spawn(move || meta_writer_loop(bg_meta, prev_handle))
        {
            Ok(handle) => {
                st.join_handle = Some(handle);
                Ok(())
            }
            Err(err) => {
                st.thread_running = false;
                Err(err)
            }
        }
    }

    fn submit(self: &Arc<Self>, kind: MetaCmdKind) -> oneshot::Receiver<Result<(), StoreError>> {
        let (tx, rx) = oneshot::channel();
        let mut st = self.mu.lock();
        if st.closing || st.closed {
            drop(st);
            let _ = tx.send(Err(StoreError::Sqlite(SqliteError::Closed)));
            return rx;
        }
        if st.queue.len() >= MAX_META_QUEUE {
            // Reap timed-out/cancelled callers before rejecting on queue full.
            st.queue.retain(|c| !c.reply.is_closed());
            if st.queue.len() >= MAX_META_QUEUE {
                drop(st);
                let _ = tx.send(Err(StoreError::Sqlite(SqliteError::Other(
                    "metadata writer queue full".to_string(),
                ))));
                return rx;
            }
        }
        if !st.thread_running {
            if let Err(err) = self.spawn_actor_locked(&mut st) {
                drop(st);
                let _ = tx.send(Err(StoreError::Io(err)));
                return rx;
            }
        }
        st.queue.push_back(MetaCmd { kind, reply: tx });
        self.cond.notify_one();
        rx
    }

    fn mark_dirty(self: &Arc<Self>) {
        if !self.deferred {
            return;
        }
        let mut st = self.mu.lock();
        st.dirty = true;
        if st.sync_deadline.is_none() && !st.closing && !st.closed {
            st.sync_deadline = Some(Instant::now() + st.interval);
            if !st.thread_running {
                if let Err(err) = self.spawn_actor_locked(&mut st) {
                    st.sync_deadline = None;
                    log_error!(
                        "spawning metadata writer thread for deferred history sync failed",
                        "error" => err,
                    );
                    return;
                }
            }
            self.cond.notify_one();
        }
    }

    fn history_stats(&self) -> HistorySyncStats {
        let st = self.mu.lock();
        HistorySyncStats {
            deferred: self.deferred,
            dirty: st.dirty,
            armed: st.sync_deadline.is_some(),
            relaxed_writes: st.relaxed_writes,
            syncs: st.syncs,
            failures: st.failures,
        }
    }

    fn with_writer<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.with_writer_inner(false, |conn, _discard| f(conn))
    }

    fn with_writer_discard_on_bad<T>(
        &self,
        f: impl FnOnce(&mut Connection, &mut bool) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.with_writer_inner(true, f)
    }

    fn with_writer_inner<T, F>(&self, default_discard: bool, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&mut Connection, &mut bool) -> Result<T, StoreError>,
    {
        let mut st = self.mu.lock();
        loop {
            if st.closing || st.closed {
                return Err(StoreError::Sqlite(SqliteError::Closed));
            }
            if !st.thread_running {
                // Fast path: actor is idle/unspawned. Pin `direct_users` so a
                // concurrently spawned actor waits for us before checking out
                // the connection from `WriterPool`.
                st.direct_users += 1;
                drop(st);

                struct DirectUserGuard<'a>(&'a MetaWriter);
                impl Drop for DirectUserGuard<'_> {
                    fn drop(&mut self) {
                        let mut st = self.0.mu.lock();
                        st.direct_users -= 1;
                        if st.direct_users == 0 {
                            self.0.cond.notify_all();
                        }
                    }
                }
                let _direct = DirectUserGuard(self);

                return if default_discard {
                    self.writer.with_conn_discard_on_bad(f)
                } else {
                    self.writer.with_conn(|conn| {
                        let mut discard = false;
                        f(conn, &mut discard)
                    })
                };
            }

            // Actor is running: request a clean `SyncMode::Full` handoff.
            st.borrow_waiters += 1;
            self.cond.notify_one();

            let wait_start = Instant::now();
            let mut waited = false;
            loop {
                match std::mem::replace(&mut st.handoff, BorrowHandoff::ActorOwned) {
                    BorrowHandoff::Available(conn_opt) => {
                        st.handoff = BorrowHandoff::BorrowerActive;
                        drop(st);
                        if waited {
                            let ns = wait_start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                            self.writer.record_wait(ns);
                        }
                        return self.run_borrowed(conn_opt, default_discard, f);
                    }
                    other => {
                        st.handoff = other;
                        if !st.thread_running {
                            // Actor exited before handing off; release our
                            // reservation and re-evaluate in the outer loop.
                            st.borrow_waiters -= 1;
                            if st.borrow_waiters == 0 {
                                self.cond.notify_all();
                            }
                            break;
                        }
                        waited = true;
                        self.borrow_cond.wait(&mut st);
                    }
                }
            }
        }
    }

    fn run_borrowed<T, F>(
        &self,
        conn_opt: Option<Connection>,
        default_discard: bool,
        f: F,
    ) -> Result<T, StoreError>
    where
        F: FnOnce(&mut Connection, &mut bool) -> Result<T, StoreError>,
    {
        /// RAII guard guaranteeing the borrowed connection (or `None` on
        /// discard/panic unwind) is always returned to the handoff slot and the
        /// next borrower or actor is woken.
        struct BorrowReturnGuard<'a> {
            meta: &'a MetaWriter,
            conn: Option<Connection>,
            discard: bool,
        }
        impl Drop for BorrowReturnGuard<'_> {
            fn drop(&mut self) {
                let default_sync = SyncMode::from_sync_full(self.meta.sync_full);
                let conn_to_return = if self.discard {
                    drop(self.conn.take());
                    self.meta.writer.return_conn(None, default_sync);
                    None
                } else if let Some(c) = self.conn.take() {
                    if !c.is_autocommit() {
                        drop(c);
                        self.meta.writer.return_conn(None, default_sync);
                        None
                    } else {
                        self.meta.writer.set_in_use(false);
                        Some(c)
                    }
                } else {
                    self.meta.writer.set_in_use(false);
                    None
                };

                let mut st = self.meta.mu.lock();
                st.handoff = BorrowHandoff::Available(conn_to_return);
                st.borrow_waiters -= 1;
                if st.borrow_waiters > 0 {
                    self.meta.borrow_cond.notify_one();
                } else {
                    self.meta.cond.notify_one();
                }
            }
        }

        let mut guard = BorrowReturnGuard {
            meta: self,
            conn: conn_opt,
            discard: default_discard,
        };

        if guard.conn.is_none() {
            let (conn, mode) = self.writer.take_conn().map_err(StoreError::from)?;
            if self.sync_full && mode != SyncMode::Full {
                let mut m = mode;
                let mut discard = false;
                if let Err(err) = ensure_sync(&conn, &mut m, SyncMode::Full, true, &mut discard) {
                    drop(conn);
                    self.writer.return_conn(None, SyncMode::Full);
                    return Err(err);
                }
            }
            guard.conn = Some(conn);
        } else {
            self.writer.set_in_use(true);
        }

        let conn = guard.conn.as_mut().expect("connection opened above");
        let mut discard = false;
        let res = f(conn, &mut discard);
        guard.discard = discard;
        res
    }

    fn close(&self) -> Result<(), StoreError> {
        let _close_guard = self.close_mu.lock();
        let handle = {
            let mut st = self.mu.lock();
            if st.closed {
                return Ok(());
            }
            st.closing = true;
            st.sync_deadline = None;
            self.cond.notify_all();
            self.borrow_cond.notify_all();
            st.join_handle.take()
        };

        if let Some(h) = handle {
            let _ = h.join();
        }

        let fallback_dirty = {
            let mut st = self.mu.lock();
            while st.thread_running || st.direct_users > 0 {
                self.cond.wait(&mut st);
            }
            if st.closed {
                return Ok(());
            }
            if let Some(res) = st.close_sync_result.take() {
                st.closed = true;
                st.sync_deadline = None;
                return res;
            }
            let dirty = self.deferred && st.dirty;
            if dirty {
                st.dirty = false;
                st.sync_deadline = None;
            } else {
                st.closed = true;
                st.sync_deadline = None;
            }
            dirty
        };

        if !fallback_dirty {
            return Ok(());
        }

        // Fallback final sync when `dirty` was marked while no actor thread was
        // running (e.g. thread spawn failed earlier).
        let ts = now_us().to_string();
        let res = self.writer.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(HISTORY_SYNC_SQL)?;
            stmt.execute(params![ts])?;
            Ok(())
        });

        let mut st = self.mu.lock();
        match &res {
            Ok(()) => {
                st.syncs += 1;
                if st.failing {
                    st.failing = false;
                    log_info!("syncing deferred run history recovered");
                }
            }
            Err(err) => {
                st.failures += 1;
                st.dirty = true;
                if !st.failing {
                    st.failing = true;
                    log_error!(
                        "syncing deferred run history failed; recent run rows and terminal states survive a daemon crash but not yet a power loss; retrying",
                        "error" => err,
                        "retry_in" => format!("{}ms", st.interval.as_millis()),
                    );
                }
            }
        }
        st.closed = true;
        st.sync_deadline = None;
        res
    }
}

/// Switches `PRAGMA synchronous` only when `sync_full` is enabled and the
/// tracked connection mode differs from `want`. Marks `*discard = true` if the
/// pragma fails so the connection is closed and reopened cleanly.
fn ensure_sync(
    conn: &Connection,
    current_sync: &mut SyncMode,
    want: SyncMode,
    sync_full: bool,
    discard: &mut bool,
) -> Result<(), StoreError> {
    if !sync_full || *current_sync == want {
        return Ok(());
    }
    let sql = match want {
        SyncMode::Normal => "PRAGMA synchronous=NORMAL",
        SyncMode::Full => "PRAGMA synchronous=FULL",
    };
    if let Err(err) = conn.execute_batch(sql) {
        *discard = true;
        return Err(StoreError::from(err));
    }
    *current_sync = want;
    Ok(())
}

/// Lazily prepared stack-owned SQLite statements bound to the actor's active
/// connection borrow. Dropped immediately before connection handoff or discard
/// (100% safe Rust, zero statement-cache hash lookups on the hot path).
struct PreparedStmts<'conn> {
    conn: &'conn Connection,
    create_run: Option<Statement<'conn>>,
    start_run: Option<Statement<'conn>>,
    finish_run: Option<Statement<'conn>>,
    set_schedule_state: Option<Statement<'conn>>,
    history_sync: Option<Statement<'conn>>,
    begin_immediate: Option<Statement<'conn>>,
    commit: Option<Statement<'conn>>,
    rollback: Option<Statement<'conn>>,
}

fn get_or_prepare<'a, 'conn>(
    slot: &'a mut Option<Statement<'conn>>,
    conn: &'conn Connection,
    sql: &str,
) -> rusqlite::Result<&'a mut Statement<'conn>> {
    if slot.is_none() {
        *slot = Some(conn.prepare(sql)?);
    }
    Ok(slot.as_mut().expect("prepared above"))
}

impl<'conn> PreparedStmts<'conn> {
    fn new(conn: &'conn Connection) -> Self {
        Self {
            conn,
            create_run: None,
            start_run: None,
            finish_run: None,
            set_schedule_state: None,
            history_sync: None,
            begin_immediate: None,
            commit: None,
            rollback: None,
        }
    }

    fn begin_immediate(&mut self) -> Result<(), StoreError> {
        let stmt = get_or_prepare(&mut self.begin_immediate, self.conn, "BEGIN IMMEDIATE")?;
        stmt.execute([])?;
        Ok(())
    }

    fn commit(&mut self) -> Result<(), StoreError> {
        let stmt = get_or_prepare(&mut self.commit, self.conn, "COMMIT")?;
        stmt.execute([])?;
        Ok(())
    }

    fn rollback(&mut self) -> Result<(), StoreError> {
        let stmt = get_or_prepare(&mut self.rollback, self.conn, "ROLLBACK")?;
        stmt.execute([])?;
        Ok(())
    }

    fn exec_history_sync(&mut self, ts: &str) -> Result<(), StoreError> {
        let stmt = get_or_prepare(&mut self.history_sync, self.conn, HISTORY_SYNC_SQL)?;
        stmt.execute(params![ts])?;
        Ok(())
    }

    fn exec_cmd(&mut self, kind: &MetaCmdKind) -> Result<(), StoreError> {
        match kind {
            MetaCmdKind::CreateRun { run, .. } => {
                let stmt = get_or_prepare(&mut self.create_run, self.conn, CREATE_RUN_SQL)?;
                exec_create_run_stmt(stmt, run)?;
                Ok(())
            }
            MetaCmdKind::StartRun {
                id,
                pid,
                pgid,
                start_id,
                at_us,
            } => {
                let stmt = get_or_prepare(&mut self.start_run, self.conn, START_RUN_SQL)?;
                let n = stmt.execute(params![pid, pgid, start_id, at_us, id])?;
                if n != 1 {
                    return Err(StoreError::InvalidTransition);
                }
                Ok(())
            }
            MetaCmdKind::FinishRun {
                id,
                status,
                reason,
                code,
                signal,
                at_us,
                bytes,
                truncated,
                usage,
                ..
            } => {
                let stmt = get_or_prepare(&mut self.finish_run, self.conn, FINISH_RUN_SQL)?;
                let (user, system, rss) = match usage {
                    Some(u) => (
                        Some(u.user_cpu_us),
                        Some(u.system_cpu_us),
                        Some(u.peak_rss_bytes),
                    ),
                    None => (None, None, None),
                };
                let n = stmt.execute(params![
                    status,
                    reason,
                    code,
                    null_str(signal),
                    at_us,
                    bytes,
                    truncated,
                    user,
                    system,
                    rss,
                    id,
                    status,
                ])?;
                if n != 1 {
                    return Err(StoreError::InvalidTransition);
                }
                Ok(())
            }
            MetaCmdKind::SetScheduleState {
                definition_id,
                hash,
                anchor_us,
                last_us,
                next_us,
            } => {
                let stmt = get_or_prepare(
                    &mut self.set_schedule_state,
                    self.conn,
                    SET_SCHEDULE_STATE_SQL,
                )?;
                stmt.execute(params![definition_id, hash, anchor_us, last_us, next_us])?;
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy)]
enum NextWork {
    Borrow,
    RunBatch,
    RunSynced,
    DeferredSync { final_sync: bool },
    IdleExit,
    CloseExit,
}

#[derive(Clone, Copy)]
enum SessionExit {
    BorrowRequested,
    DiscardConn,
    IdleTimeout,
    Closing,
    ClosingDiscard,
}

fn fail_all_cmds(batch: &mut Vec<MetaCmd>, err: StoreError) {
    let mut primary = Some(err);
    for cmd in batch.drain(..) {
        let e = primary
            .take()
            .expect("primary error replenished with duplicate");
        primary = Some(duplicate_batch_error(&e));
        let _ = cmd.reply.send(Err(e));
    }
}

fn run_deferred_sync(
    meta: &MetaWriter,
    conn: &Connection,
    stmts: &mut PreparedStmts<'_>,
    current_sync: &mut SyncMode,
    final_sync: bool,
) -> (Result<(), StoreError>, bool) {
    {
        let mut st = meta.mu.lock();
        if !final_sync {
            st.sync_deadline = None;
        }
        if !st.dirty || (st.closing && !final_sync) {
            return (Ok(()), false);
        }
        // Cleared before writing so any concurrent write marks dirty again.
        st.dirty = false;
    }

    let mut discard = false;
    let res = match ensure_sync(conn, current_sync, SyncMode::Full, meta.sync_full, &mut discard) {
        Ok(()) => {
            let ts = now_us().to_string();
            stmts.exec_history_sync(&ts)
        }
        Err(err) => Err(err),
    };

    let mut st = meta.mu.lock();
    match res {
        Err(err) => {
            st.failures += 1;
            st.dirty = true;
            if !final_sync && !st.closing && st.sync_deadline.is_none() {
                st.sync_deadline = Some(Instant::now() + st.interval);
            }
            if !st.failing {
                st.failing = true;
                log_error!(
                    "syncing deferred run history failed; recent run rows and terminal states survive a daemon crash but not yet a power loss; retrying",
                    "error" => err,
                    "retry_in" => format!("{}ms", st.interval.as_millis()),
                );
            }
            (Err(err), discard)
        }
        Ok(()) => {
            st.syncs += 1;
            if st.failing {
                st.failing = false;
                log_info!("syncing deferred run history recovered");
            }
            (Ok(()), discard)
        }
    }
}

/// Executes 2..=MAX_META_BATCH relaxed commands in one `BEGIN IMMEDIATE ...
/// COMMIT` group commit. Returns `true` if the connection remains healthy in
/// autocommit mode, or `false` if it must be discarded.
fn exec_relaxed_batch(
    meta: &MetaWriter,
    conn: &Connection,
    stmts: &mut PreparedStmts<'_>,
    batch: &mut Vec<MetaCmd>,
) -> bool {
    if let Err(err) = stmts.begin_immediate() {
        let healthy = conn.is_autocommit();
        fail_all_cmds(batch, err);
        return healthy;
    }

    let mut results: Vec<Result<(), StoreError>> = Vec::with_capacity(batch.len());
    let mut abort_err: Option<StoreError> = None;

    for cmd in batch.iter() {
        match stmts.exec_cmd(&cmd.kind) {
            Ok(()) => results.push(Ok(())),
            Err(err) => {
                // Statement-local constraint / InvalidTransition errors leave
                // the enclosing transaction open so sibling commands commit.
                let statement_local = (err.is_constraint_error()
                    || matches!(err, StoreError::InvalidTransition))
                    && !conn.is_autocommit();
                if statement_local {
                    results.push(Err(err));
                } else {
                    abort_err = Some(err);
                    break;
                }
            }
        }
    }

    let mut healthy = true;

    if abort_err.is_none() {
        if let Err(commit_err) = stmts.commit() {
            abort_err = Some(commit_err);
        }
    }

    if let Some(err) = abort_err {
        if !conn.is_autocommit() && (stmts.rollback().is_err() || !conn.is_autocommit()) {
            healthy = false;
        }
        // Never send Ok(()) to any item when the batch transaction rolled back.
        let mut primary_err = Some(err);
        let mut next_err = || -> StoreError {
            let e = primary_err
                .take()
                .expect("primary error replenished with duplicate");
            primary_err = Some(duplicate_batch_error(&e));
            e
        };
        let mut res_iter = results.into_iter();
        for cmd in batch.drain(..) {
            let reply_res = match res_iter.next() {
                Some(Err(local_err)) => Err(local_err),
                Some(Ok(())) | None => Err(next_err()),
            };
            let _ = cmd.reply.send(reply_res);
        }
        return healthy;
    }

    // COMMIT succeeded: update deferred history sync stats in one lock BEFORE
    // sending replies so awaiting callers observe updated stats immediately.
    if meta.deferred {
        let mut any_ok = false;
        let mut history_ok_count = 0u64;
        for (cmd, res) in batch.iter().zip(results.iter()) {
            if res.is_ok() {
                any_ok = true;
                if cmd.kind.is_history_write() {
                    history_ok_count += 1;
                }
            }
        }
        if any_ok {
            let mut st = meta.mu.lock();
            st.dirty = true;
            if st.sync_deadline.is_none() && !st.closing {
                st.sync_deadline = Some(Instant::now() + st.interval);
            }
            st.relaxed_writes += history_ok_count;
        }
    }

    for (cmd, res) in batch.drain(..).zip(results) {
        let _ = cmd.reply.send(res);
    }

    conn.is_autocommit()
}

fn run_conn_session(
    meta: &MetaWriter,
    conn: &Connection,
    current_sync: &mut SyncMode,
) -> SessionExit {
    let mut stmts = PreparedStmts::new(conn);
    let mut batch: Vec<MetaCmd> = Vec::with_capacity(MAX_META_BATCH);

    loop {
        batch.clear();
        let work = {
            let mut st = meta.mu.lock();
            let mut idle_deadline: Option<Instant> = None;
            loop {
                if st.borrow_waiters > 0 {
                    break NextWork::Borrow;
                }

                // Keep ADR-23 ~2 s sync bounded even under continuous writes.
                if !st.closing
                    && st.dirty
                    && meta.deferred
                    && st.sync_deadline.is_some_and(|d| Instant::now() >= d)
                {
                    break NextWork::DeferredSync { final_sync: false };
                }

                let first = loop {
                    match st.queue.pop_front() {
                        Some(cmd) if cmd.reply.is_closed() => continue,
                        other => break other,
                    }
                };

                if let Some(first) = first {
                    let relaxed = first.kind.is_relaxed(meta.deferred, meta.sync_full);
                    batch.push(first);
                    if relaxed {
                        while batch.len() < MAX_META_BATCH {
                            match st.queue.front() {
                                None => break,
                                Some(front) if front.reply.is_closed() => {
                                    let _ = st.queue.pop_front();
                                }
                                Some(front)
                                    if !front.kind.is_relaxed(meta.deferred, meta.sync_full) =>
                                {
                                    break;
                                }
                                Some(_) => {
                                    batch.push(st.queue.pop_front().expect("checked front"));
                                }
                            }
                        }
                        break NextWork::RunBatch;
                    }
                    break NextWork::RunSynced;
                }

                if st.closing {
                    if st.dirty && meta.deferred && st.close_sync_result.is_none() {
                        break NextWork::DeferredSync { final_sync: true };
                    }
                    break NextWork::CloseExit;
                }

                if st.dirty && meta.deferred {
                    idle_deadline = None;
                    let interval = st.interval;
                    let deadline = *st
                        .sync_deadline
                        .get_or_insert_with(|| Instant::now() + interval);
                    if Instant::now() >= deadline {
                        break NextWork::DeferredSync { final_sync: false };
                    }
                    meta.writer.set_in_use(false);
                    meta.cond.wait_until(&mut st, deadline);
                    continue;
                }

                let deadline =
                    *idle_deadline.get_or_insert_with(|| Instant::now() + st.idle_timeout);
                if Instant::now() >= deadline {
                    break NextWork::IdleExit;
                }
                meta.writer.set_in_use(false);
                let res = meta.cond.wait_until(&mut st, deadline);
                if res.timed_out()
                    && st.queue.is_empty()
                    && !(st.dirty && meta.deferred)
                    && st.borrow_waiters == 0
                    && !st.closing
                {
                    break NextWork::IdleExit;
                }
            }
        };

        match work {
            NextWork::Borrow => return SessionExit::BorrowRequested,
            NextWork::IdleExit => return SessionExit::IdleTimeout,
            NextWork::CloseExit => return SessionExit::Closing,

            NextWork::DeferredSync { final_sync } => {
                meta.writer.set_in_use(true);
                let (res, discard) =
                    run_deferred_sync(meta, conn, &mut stmts, current_sync, final_sync);
                if final_sync {
                    meta.mu.lock().close_sync_result = Some(res);
                    return if discard {
                        SessionExit::ClosingDiscard
                    } else {
                        SessionExit::Closing
                    };
                }
                if discard {
                    return SessionExit::DiscardConn;
                }
            }

            NextWork::RunSynced => {
                meta.writer.set_in_use(true);
                let cmd = batch.pop().expect("RunSynced has one command");
                let mut discard = false;
                let res = match ensure_sync(
                    conn,
                    current_sync,
                    SyncMode::Full,
                    meta.sync_full,
                    &mut discard,
                ) {
                    Ok(()) => stmts.exec_cmd(&cmd.kind),
                    Err(err) => Err(err),
                };
                let _ = cmd.reply.send(res);
                if discard || !conn.is_autocommit() {
                    return SessionExit::DiscardConn;
                }
            }

            NextWork::RunBatch => {
                meta.writer.set_in_use(true);
                let mut discard = false;
                if let Err(err) = ensure_sync(
                    conn,
                    current_sync,
                    SyncMode::Normal,
                    meta.sync_full,
                    &mut discard,
                ) {
                    fail_all_cmds(&mut batch, err);
                    return SessionExit::DiscardConn;
                }

                if batch.len() == 1 {
                    // Single relaxed write: zero-delay autocommit with no extra
                    // BEGIN/COMMIT overhead.
                    let cmd = batch.pop().expect("len == 1");
                    let is_hist = cmd.kind.is_history_write();
                    let res = stmts.exec_cmd(&cmd.kind);
                    if meta.deferred && res.is_ok() {
                        let mut st = meta.mu.lock();
                        st.dirty = true;
                        if st.sync_deadline.is_none() && !st.closing {
                            st.sync_deadline = Some(Instant::now() + st.interval);
                        }
                        if is_hist {
                            st.relaxed_writes += 1;
                        }
                    }
                    let _ = cmd.reply.send(res);
                    if !conn.is_autocommit() {
                        return SessionExit::DiscardConn;
                    }
                } else if !exec_relaxed_batch(meta, conn, &mut stmts, &mut batch) {
                    return SessionExit::DiscardConn;
                }
            }
        }
    }
}

fn meta_writer_loop(meta: Arc<MetaWriter>, prev_handle: Option<JoinHandle<()>>) {
    // Reap any previously idle-exited actor thread handle without delaying the
    // caller that triggered respawn.
    if let Some(prev) = prev_handle {
        let _ = prev.join();
    }

    /// Panic-unwind safety guard: declared before `conn_opt` so `conn_opt`
    /// closes first on unwind, then `cleanup` discards the pool slot, clears
    /// `thread_running`, fails stranded commands, and wakes all waiters.
    struct ActorCleanupGuard {
        meta: Arc<MetaWriter>,
        armed: bool,
    }
    impl Drop for ActorCleanupGuard {
        fn drop(&mut self) {
            if !self.armed {
                return;
            }
            let default_sync = SyncMode::from_sync_full(self.meta.sync_full);
            let mut st = self.meta.mu.lock();
            self.meta.writer.return_conn(None, default_sync);
            st.thread_running = false;
            st.handoff = BorrowHandoff::ActorOwned;
            while let Some(cmd) = st.queue.pop_front() {
                let _ = cmd.reply.send(Err(StoreError::Sqlite(SqliteError::Other(
                    "metadata writer stopped unexpectedly".to_string(),
                ))));
            }
            self.meta.borrow_cond.notify_all();
            self.meta.cond.notify_all();
        }
    }

    let mut cleanup = ActorCleanupGuard {
        meta: Arc::clone(&meta),
        armed: true,
    };

    // Wait for any in-flight direct `with_writer` caller that began before
    // `thread_running` became `true` before checking out the writer connection.
    {
        let mut st = meta.mu.lock();
        while st.direct_users > 0 {
            meta.cond.wait(&mut st);
        }
    }

    let default_sync = SyncMode::from_sync_full(meta.sync_full);
    let mut conn_opt: Option<Connection> = None;
    let mut current_sync = default_sync;

    loop {
        let need_borrow = meta.mu.lock().borrow_waiters > 0;
        if need_borrow {
            if let Some(ref conn) = conn_opt {
                let mut discard = false;
                if ensure_sync(
                    conn,
                    &mut current_sync,
                    SyncMode::Full,
                    meta.sync_full,
                    &mut discard,
                )
                .is_err()
                    || discard
                {
                    drop(conn_opt.take());
                    meta.writer.return_conn(None, default_sync);
                    current_sync = default_sync;
                }
            }
            meta.writer.set_in_use(false);

            let mut st = meta.mu.lock();
            st.handoff = BorrowHandoff::Available(conn_opt.take());
            meta.borrow_cond.notify_one();
            loop {
                if st.borrow_waiters == 0 && matches!(st.handoff, BorrowHandoff::Available(_)) {
                    if let BorrowHandoff::Available(returned) =
                        std::mem::replace(&mut st.handoff, BorrowHandoff::ActorOwned)
                    {
                        conn_opt = returned;
                        current_sync = default_sync;
                    }
                    break;
                }
                meta.cond.wait(&mut st);
            }
            continue;
        }

        if conn_opt.is_none() {
            match meta.writer.take_conn() {
                Ok((conn, mode)) => {
                    conn_opt = Some(conn);
                    current_sync = mode;
                }
                Err(err) => {
                    let open_err = StoreError::from(err);
                    let fallback_msg = open_err.to_string();
                    let mut first_err = Some(open_err);
                    let mut st = meta.mu.lock();
                    while let Some(cmd) = st.queue.pop_front() {
                        if cmd.reply.is_closed() {
                            continue;
                        }
                        let reply_err = first_err.take().unwrap_or_else(|| {
                            StoreError::Sqlite(SqliteError::Other(fallback_msg.clone()))
                        });
                        let _ = cmd.reply.send(Err(reply_err));
                    }
                    let err_for_sync = first_err
                        .unwrap_or_else(|| StoreError::Sqlite(SqliteError::Other(fallback_msg)));

                    if st.closing {
                        if st.dirty && meta.deferred && st.close_sync_result.is_none() {
                            st.failures += 1;
                            if !st.failing {
                                st.failing = true;
                                log_error!(
                                    "syncing deferred run history failed; recent run rows and terminal states survive a daemon crash but not yet a power loss; retrying",
                                    "error" => err_for_sync,
                                    "retry_in" => format!("{}ms", st.interval.as_millis()),
                                );
                            }
                            st.close_sync_result = Some(Err(err_for_sync));
                        }
                        if st.borrow_waiters > 0 {
                            continue;
                        }
                        meta.writer.return_conn(None, default_sync);
                        st.thread_running = false;
                        meta.borrow_cond.notify_all();
                        meta.cond.notify_all();
                        cleanup.armed = false;
                        return;
                    }

                    if st.dirty && meta.deferred {
                        let due = st.sync_deadline.is_none_or(|d| Instant::now() >= d);
                        if due {
                            st.failures += 1;
                            st.sync_deadline = Some(Instant::now() + st.interval);
                            if !st.failing {
                                st.failing = true;
                                log_error!(
                                    "syncing deferred run history failed; recent run rows and terminal states survive a daemon crash but not yet a power loss; retrying",
                                    "error" => err_for_sync,
                                    "retry_in" => format!("{}ms", st.interval.as_millis()),
                                );
                            }
                        }
                        if let Some(deadline) = st.sync_deadline {
                            meta.cond.wait_until(&mut st, deadline);
                        }
                    } else if st.queue.is_empty() && st.borrow_waiters == 0 {
                        meta.writer.return_conn(None, default_sync);
                        st.thread_running = false;
                        meta.borrow_cond.notify_all();
                        meta.cond.notify_all();
                        cleanup.armed = false;
                        return;
                    }
                    continue;
                }
            }
        }

        let exit = {
            let conn = conn_opt.as_ref().expect("connection opened above");
            run_conn_session(&meta, conn, &mut current_sync)
        };

        match exit {
            SessionExit::BorrowRequested => continue,
            SessionExit::DiscardConn => {
                drop(conn_opt.take());
                meta.writer.return_conn(None, default_sync);
                current_sync = default_sync;
                continue;
            }
            SessionExit::IdleTimeout => {
                if let Some(ref conn) = conn_opt {
                    let mut discard = false;
                    if ensure_sync(
                        conn,
                        &mut current_sync,
                        SyncMode::Full,
                        meta.sync_full,
                        &mut discard,
                    )
                    .is_err()
                        || discard
                    {
                        drop(conn_opt.take());
                        meta.writer.return_conn(None, default_sync);
                        current_sync = default_sync;
                    } else if meta.profile.sqlite_shrink_on_idle() {
                        sqlite::shrink_connection_memory(conn);
                    }
                }
                let mut st = meta.mu.lock();
                if st.queue.is_empty()
                    && !(st.dirty && meta.deferred)
                    && st.borrow_waiters == 0
                    && !st.closing
                {
                    meta.writer.return_conn(conn_opt.take(), current_sync);
                    st.thread_running = false;
                    meta.borrow_cond.notify_all();
                    meta.cond.notify_all();
                    cleanup.armed = false;
                    drop(st);
                    meta.profile.maybe_trim_allocator();
                    return;
                }
                continue;
            }
            SessionExit::ClosingDiscard => {
                drop(conn_opt.take());
                let mut st = meta.mu.lock();
                if st.borrow_waiters > 0 {
                    meta.writer.return_conn(None, default_sync);
                    current_sync = default_sync;
                    continue;
                }
                meta.writer.return_conn(None, default_sync);
                st.thread_running = false;
                meta.borrow_cond.notify_all();
                meta.cond.notify_all();
                cleanup.armed = false;
                return;
            }
            SessionExit::Closing => {
                if let Some(ref conn) = conn_opt {
                    let mut discard = false;
                    if ensure_sync(
                        conn,
                        &mut current_sync,
                        SyncMode::Full,
                        meta.sync_full,
                        &mut discard,
                    )
                    .is_err()
                        || discard
                    {
                        drop(conn_opt.take());
                        meta.writer.return_conn(None, default_sync);
                        current_sync = default_sync;
                    }
                }
                let mut st = meta.mu.lock();
                if st.borrow_waiters > 0 {
                    continue;
                }
                if st.close_sync_result.is_none()
                    && (!st.queue.is_empty() || (st.dirty && meta.deferred))
                {
                    continue;
                }
                meta.writer.return_conn(conn_opt.take(), current_sync);
                st.thread_running = false;
                meta.borrow_cond.notify_all();
                meta.cond.notify_all();
                cleanup.armed = false;
                return;
            }
        }
    }
}

/// Metadata store owning `minicrond.db`.
///
/// Uses a single warm writer connection and a bounded read-only pool so API
/// reads and metrics never stall run transitions or schedule state.
pub struct Store {
    backend: Arc<Backend>,
    read_only: bool,
    sync_full: bool,
    mutations_seq: AtomicU64,
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl Store {
    /// Opens or initializes `minicrond.db` inside `data_dir`.
    ///
    /// Falls back to an immutable read-only open when the directory or volume
    /// is not writable and an existing database has the current schema (ADR-16).
    /// Always refuses unsupported/pre-0.6/newer schemas immediately.
    pub fn open(data_dir: &Path, opt: sqlite::Options) -> Result<Arc<Self>, StoreError> {
        let env_val = std::env::var(HISTORY_SYNC_ENV).ok();
        Self::open_with_history_env(data_dir, opt, env_val.as_deref())
    }

    fn open_with_history_env(
        data_dir: &Path,
        opt: sqlite::Options,
        history_env: Option<&str>,
    ) -> Result<Arc<Self>, StoreError> {
        std::fs::create_dir_all(data_dir)?;
        make_private(data_dir)?;

        let path = data_dir.join("minicrond.db");
        let sync_full = opt.sync_full();
        let profile = opt.profile;

        let writer = match WriterPool::open(&path, opt) {
            Ok(w) => w,
            Err(err) => {
                return open_read_only(&path, profile, StoreError::from(err));
            }
        };

        if let Err(err) = init_schema(&writer) {
            writer.close();
            if matches!(err, StoreError::UnsupportedSchema(_)) {
                return Err(err);
            }
            return open_read_only(&path, profile, err);
        }

        let reader = match ReaderPool::open_reader_with_profile(&path, profile) {
            Ok(r) => r,
            Err(err) => {
                writer.close();
                return Err(StoreError::from(err));
            }
        };

        let writer = Arc::new(writer);
        let meta = Arc::new(MetaWriter::new(
            Arc::clone(&writer),
            profile,
            sync_full,
            history_env,
        ));
        let store = Arc::new(Self {
            backend: Arc::new(Backend::ReadWrite {
                writer,
                reader,
                meta,
            }),
            read_only: false,
            sync_full,
            mutations_seq: AtomicU64::new(0),
        });

        for suffix in ["", "-wal", "-shm"] {
            let db_path = if suffix.is_empty() {
                path.clone()
            } else {
                let mut os = path.as_os_str().to_os_string();
                os.push(suffix);
                os.into()
            };
            if let Err(err) = make_private(&db_path) {
                if err.kind() != io::ErrorKind::NotFound {
                    let _ = store.close();
                    return Err(StoreError::Io(err));
                }
            }
        }

        Ok(store)
    }

    /// Reports whether the metadata database was opened read-only because the
    /// data directory is not writable (ADR-16).
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// Monotonic counter incremented whenever runs, definitions, idempotency
    /// keys, or alert channels are mutated. Used to skip idle maintenance
    /// sweeps when nothing changed.
    pub fn mutations_seq(&self) -> u64 {
        self.mutations_seq.load(Ordering::Acquire)
    }

    #[inline]
    fn bump_mutations(&self) {
        self.mutations_seq.fetch_add(1, Ordering::Release);
    }

    /// Releases unused SQLite page-cache memory and closes idle read-only
    /// connections.
    pub fn shrink_idle(&self) {
        self.backend.shrink_idle();
    }

    /// Fast read-only probe checking whether any rows exist that retention or
    /// metadata pruning could ever act on (including over time). Uses the
    /// already-open writer connection so idle checks do not open a lazy reader.
    pub fn has_prunable_rows(&self, audit_keep: usize) -> Result<bool, StoreError> {
        self.backend.with_writer(|conn| {
            let has_any: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs)
                 OR EXISTS(SELECT 1 FROM idempotency)
                 OR (SELECT COUNT(*) FROM audit) > ?
                 OR EXISTS(SELECT 1 FROM definition_revisions GROUP BY definition_id HAVING COUNT(*) > 100)",
                params![audit_keep as i64],
                |r| r.get(0),
            )?;
            Ok(has_any)
        })
    }

    /// Checks database connectivity.
    pub fn ping(&self) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let _: i64 = conn.query_row("SELECT 1", [], |r| r.get(0))?;
            Ok(())
        })
    }

    /// Returns `(writer_stats, reader_stats)` for `/api/v1/daemon`.
    pub fn pool_stats(&self) -> (PoolStats, PoolStats) {
        self.backend.pool_stats()
    }

    /// Reads `PRAGMA user_version`.
    pub fn schema_version(&self) -> Result<i32, StoreError> {
        self.backend.with_writer(|conn| {
            let v: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            Ok(v)
        })
    }

    /// Returns a snapshot of deferred history sync counters (ADR-23).
    pub fn history_sync_stats(&self) -> HistorySyncStats {
        self.backend.history_sync_stats()
    }

    /// Stops the metadata writer actor, drains queued writes, flushes any dirty
    /// history with a final `FULL` commit, and closes both connection pools.
    /// Idempotent.
    pub fn close(&self) -> Result<(), StoreError> {
        self.backend.close()
    }

    async fn submit_await(&self, kind: MetaCmdKind) -> Result<(), StoreError> {
        if self.read_only {
            return Err(readonly_storage_error());
        }
        self.backend
            .submit(kind)
            .await
            .unwrap_or_else(|_| Err(StoreError::Sqlite(SqliteError::Closed)))
    }

    /// Runs `f` on the writer connection with `PRAGMA synchronous=NORMAL` and
    /// restores `PRAGMA synchronous=FULL` afterwards (ADR-18). Discards the
    /// connection if setting or restoring the pragma fails.
    fn relaxed<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if !self.sync_full || self.read_only {
            return self.backend.with_writer(f);
        }
        let mut ran = false;
        let res = self.backend.with_writer_discard_on_bad(|conn, discard| {
            if let Err(err) = conn.execute_batch("PRAGMA synchronous=NORMAL") {
                *discard = true;
                return Err(StoreError::from(err));
            }
            ran = true;
            let op_res = f(conn);
            if let Err(rerr) = conn.execute_batch("PRAGMA synchronous=FULL") {
                *discard = true;
                return match op_res {
                    Err(e) => Err(e),
                    Ok(_) => Err(StoreError::from(rerr)),
                };
            }
            op_res
        });
        if ran {
            // Marked even when f failed: a partially committed write may have
            // reached the WAL, and one extra sync costs one fsync.
            self.backend.mark_history_dirty();
        }
        res
    }

    fn exec_history(
        &self,
        synced: bool,
        sql: &str,
        exec: impl FnOnce(&mut rusqlite::CachedStatement<'_>) -> rusqlite::Result<usize>,
    ) -> Result<usize, StoreError> {
        if synced || !self.backend.is_deferred() {
            return self.backend.with_writer(|conn| {
                let mut stmt = conn.prepare_cached(sql)?;
                Ok(exec(&mut stmt)?)
            });
        }
        let res = self.relaxed(|conn| {
            let mut stmt = conn.prepare_cached(sql)?;
            Ok(exec(&mut stmt)?)
        });
        self.backend.record_relaxed_history_write();
        res
    }

    // -------------------------------------------------------------------------
    // Meta
    // -------------------------------------------------------------------------

    pub fn meta(&self, key: &str) -> Result<String, StoreError> {
        self.backend.with_writer(|conn| {
            let val: String =
                conn.query_row("SELECT value FROM meta WHERE key=?", params![key], |r| {
                    r.get(0)
                })?;
            Ok(val)
        })
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![key, value],
            )?;
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Definitions
    // -------------------------------------------------------------------------

    /// Lists all active definitions using the writer connection.
    pub fn definitions(&self) -> Result<Vec<Definition>, StoreError> {
        self.backend.with_writer(|conn| query_definitions(conn))
    }

    /// Lists all active definitions using the read pool (for API listings and
    /// exports).
    pub fn read_definitions(&self) -> Result<Vec<Definition>, StoreError> {
        self.backend.with_reader(query_definitions)
    }

    /// Lists all definitions including soft-deleted ones on the read pool so
    /// retention sweeps continue to prune deleted jobs' run history.
    pub fn retention_definitions(&self) -> Result<Vec<Definition>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt = conn
                .prepare("SELECT definition_id,spec,revision,enabled FROM definitions ORDER BY name")?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            })?;
            let mut out = Vec::new();
            for row in rows {
                let (id, raw, revision, enabled) = row?;
                let mut d: Definition = serde_json::from_str(&raw)?;
                d.id = id;
                d.revision = revision;
                d.enabled = Some(enabled);
                out.push(d);
            }
            Ok(out)
        })
    }

    /// Loads one active definition and its `spec_hash` using the writer.
    pub fn definition(&self, name: &str) -> Result<(Definition, String), StoreError> {
        self.backend.with_writer(|conn| query_definition(conn, name))
    }

    /// Loads one active definition and its `spec_hash` using the read pool.
    pub fn read_definition(&self, name: &str) -> Result<(Definition, String), StoreError> {
        self.backend.with_reader(|conn| query_definition(conn, name))
    }

    /// Creates or updates a registry definition with optional optimistic
    /// revision check (`expected_rev != 0`).
    pub fn put_definition(
        &self,
        d: Definition,
        expected_rev: i64,
        actor: &str,
    ) -> Result<Definition, StoreError> {
        self.put_definition_inner(d, expected_rev, actor, false)
    }

    /// Claims a definition name atomically only if it has never been used
    /// (including by a soft-deleted definition).
    pub fn create_definition(
        &self,
        d: Definition,
        actor: &str,
    ) -> Result<Definition, StoreError> {
        self.put_definition_inner(d, 0, actor, true)
    }

    fn put_definition_inner(
        &self,
        mut d: Definition,
        expected: i64,
        actor: &str,
        create_only: bool,
    ) -> Result<Definition, StoreError> {
        d.source.clear();
        let (bytes, hash) = canonical_definition(&d)?;
        let spec_str = String::from_utf8(bytes).expect("canonical JSON is valid UTF-8");

        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            validate_alert_references_tx(&tx, &d)?;
            let now = now_us();
            let existing: Option<(i64, i64, String, Option<i64>, String)> = tx
                .query_row(
                    "SELECT definition_id,revision,spec,deleted_us,source FROM definitions WHERE name=?",
                    params![&d.name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .optional()?;

            let (id, rev, before) = match existing {
                Some((_, _, _, _, ref source)) if source == SOURCE_CONFIG => {
                    return Err(StoreError::ReadOnly);
                }
                None => {
                    tx.execute(
                        "INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?)",
                        params![&d.name, &d.kind, &spec_str, &hash, d.is_enabled(), now, now],
                    )?;
                    (tx.last_insert_rowid(), 1, String::new())
                }
                Some((id, mut rev, before, deleted, _)) => {
                    if create_only {
                        return Err(StoreError::RevisionConflict);
                    }
                    if deleted.is_none() && expected != 0 && expected != rev {
                        return Err(StoreError::RevisionConflict);
                    }
                    if deleted.is_some() && expected != 0 {
                        return Err(StoreError::RevisionConflict);
                    }
                    rev += 1;
                    tx.execute(
                        "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?",
                        params![&d.kind, &spec_str, &hash, rev, d.is_enabled(), now, id],
                    )?;
                    if !d.is_enabled() {
                        drop_definition_queued_tx(&tx, id, "definition_disabled", now)?;
                    }
                    (id, rev, before)
                }
            };

            tx.execute(
                "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)",
                params![id, rev, &spec_str, &hash, actor, now],
            )?;
            tx.execute(
                "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)",
                params![now, actor, "update", &d.name, &before, &spec_str],
            )?;
            tx.commit()?;
            d.id = id;
            d.revision = rev;
            self.bump_mutations();
            Ok(d)
        })
    }

    /// Atomically imports registry-owned definitions, refusing any collision
    /// with a config-owned definition.
    pub fn import_definitions(&self, defs: &[Definition], actor: &str) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let now = now_us();
            for def in defs {
                validate_alert_references_tx(&tx, def)?;
                let mut d = def.clone();
                d.source.clear();
                let (bytes, hash) = canonical_definition(&d)?;
                let spec_str = String::from_utf8(bytes).expect("canonical JSON is valid UTF-8");

                let existing: Option<(i64, i64, String, Option<i64>, String)> = tx
                    .query_row(
                        "SELECT definition_id,revision,spec,deleted_us,source FROM definitions WHERE name=?",
                        params![&d.name],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                    )
                    .optional()?;

                let (id, rev, before) = match existing {
                    Some((_, _, _, _, ref source)) if source == SOURCE_CONFIG => {
                        return Err(StoreError::ReadOnly);
                    }
                    None => {
                        tx.execute(
                            "INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?)",
                            params![&d.name, &d.kind, &spec_str, &hash, d.is_enabled(), now, now],
                        )?;
                        (tx.last_insert_rowid(), 1, String::new())
                    }
                    Some((id, mut rev, before, _, _)) => {
                        rev += 1;
                        tx.execute(
                            "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?",
                            params![&d.kind, &spec_str, &hash, rev, d.is_enabled(), now, id],
                        )?;
                        if !d.is_enabled() {
                            drop_definition_queued_tx(&tx, id, "definition_disabled", now)?;
                        }
                        (id, rev, before)
                    }
                };

                tx.execute(
                    "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)",
                    params![id, rev, &spec_str, &hash, actor, now],
                )?;
                tx.execute(
                    "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)",
                    params![now, actor, "import", &d.name, &before, &spec_str],
                )?;
            }
            tx.commit()?;
            self.bump_mutations();
            Ok(())
        })
    }

    /// Atomically mirrors config-file definitions into the registry.
    /// Names already owned by an API definition are never taken over.
    pub fn sync_config_definitions(&self, defs: &[Definition]) -> Result<(), StoreError> {
        let mut prepared = Vec::with_capacity(defs.len());
        let mut unique_names = HashSet::with_capacity(defs.len());
        let mut has_duplicate_names = false;
        for def in defs {
            if !unique_names.insert(def.name.as_str()) {
                has_duplicate_names = true;
            }
            let mut d = def.clone();
            d.source = SOURCE_CONFIG.to_string();
            let (bytes, hash) = canonical_definition(&d)?;
            let spec_str = String::from_utf8(bytes).expect("canonical JSON is valid UTF-8");
            prepared.push((d, spec_str, hash));
        }

        let wrote = self.backend.with_writer(|conn| {
            // Fast read-only check before opening a write transaction so warm
            // restarts with unchanged config definitions issue zero writes/fsyncs.
            if !has_duplicate_names {
                let mut needs_write = false;
                for (d, _, hash) in &prepared {
                    validate_alert_references_conn(conn, d)?;
                    let existing: Option<(String, String, Option<i64>)> = conn
                        .query_row(
                            "SELECT spec_hash,source,deleted_us FROM definitions WHERE name=?",
                            params![&d.name],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .optional()?;
                    match existing {
                        Some((_, source, _)) if source != SOURCE_CONFIG => {
                            return Err(StoreError::InvalidInput(format!(
                                "config definition {:?} conflicts with registry definition",
                                d.name
                            )));
                        }
                        Some((old_hash, _, None)) if &old_hash == hash => {}
                        _ => {
                            needs_write = true;
                            break;
                        }
                    }
                }
                if !needs_write {
                    let active_config_count: i64 = conn.query_row(
                        "SELECT COUNT(*) FROM definitions WHERE source='config' AND deleted_us IS NULL",
                        [],
                        |r| r.get(0),
                    )?;
                    if active_config_count as usize == prepared.len() {
                        return Ok(false);
                    }
                }
            }

            let tx = begin_immediate(conn)?;
            let now = now_us();
            let mut seen = HashSet::with_capacity(prepared.len());

            for (d, spec_str, hash) in &prepared {
                validate_alert_references_conn(&tx, d)?;
                seen.insert(d.name.as_str());

                let existing: Option<(i64, i64, String, String, String, Option<i64>)> = tx
                    .query_row(
                        "SELECT definition_id,revision,spec,spec_hash,source,deleted_us FROM definitions WHERE name=?",
                        params![&d.name],
                        |r| {
                            Ok((
                                r.get(0)?,
                                r.get(1)?,
                                r.get(2)?,
                                r.get(3)?,
                                r.get(4)?,
                                r.get(5)?,
                            ))
                        },
                    )
                    .optional()?;

                let (id, rev, before) = match existing {
                    None => {
                        tx.execute(
                            "INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,source,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?,?)",
                            params![
                                &d.name,
                                &d.kind,
                                spec_str,
                                hash,
                                d.is_enabled(),
                                SOURCE_CONFIG,
                                now,
                                now,
                            ],
                        )?;
                        (tx.last_insert_rowid(), 1, String::new())
                    }
                    Some((id, mut rev, before, old_hash, source, deleted)) => {
                        if source != SOURCE_CONFIG {
                            return Err(StoreError::InvalidInput(format!(
                                "config definition {:?} conflicts with registry definition",
                                d.name
                            )));
                        }
                        if old_hash == *hash && deleted.is_none() {
                            continue;
                        }
                        rev += 1;
                        tx.execute(
                            "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?",
                            params![&d.kind, spec_str, hash, rev, d.is_enabled(), now, id],
                        )?;
                        if !d.is_enabled() {
                            drop_definition_queued_tx(&tx, id, "definition_disabled", now)?;
                        }
                        (id, rev, before)
                    }
                };

                tx.execute(
                    "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)",
                    params![id, rev, spec_str, hash, SOURCE_CONFIG, now],
                )?;
                tx.execute(
                    "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)",
                    params![now, SOURCE_CONFIG, "sync", &d.name, &before, spec_str],
                )?;
            }

            let removed: Vec<(i64, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT definition_id,name FROM definitions WHERE source='config' AND deleted_us IS NULL",
                )?;
                let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
                let mut list = Vec::new();
                for row in rows {
                    let (id, name) = row?;
                    if !seen.contains(name.as_str()) {
                        list.push((id, name));
                    }
                }
                list
            };

            for (id, name) in removed {
                tx.execute(
                    "UPDATE definitions SET deleted_us=?,enabled=0,updated_us=? WHERE definition_id=?",
                    params![now, now, id],
                )?;
                tx.execute(
                    "INSERT INTO audit(at_us,actor,action,target) VALUES(?,?,?,?)",
                    params![now, SOURCE_CONFIG, "remove", &name],
                )?;
                drop_definition_queued_tx(&tx, id, "definition_removed", now)?;
            }

            tx.commit()?;
            Ok(true)
        })?;
        if wrote {
            self.bump_mutations();
        }
        Ok(())
    }

    /// Soft-deletes a registry-owned definition and skips any queued runs.
    pub fn delete_definition(&self, name: &str, actor: &str) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let (definition_id, before, source): (i64, String, String) = tx.query_row(
                "SELECT definition_id,spec,source FROM definitions WHERE name=? AND deleted_us IS NULL",
                params![name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            if source == SOURCE_CONFIG {
                return Err(StoreError::ReadOnly);
            }
            let now = now_us();
            tx.execute(
                "UPDATE definitions SET deleted_us=?,enabled=0,updated_us=? WHERE name=?",
                params![now, now, name],
            )?;
            tx.execute(
                "INSERT INTO audit(at_us,actor,action,target,before) VALUES(?,?,?,?,?)",
                params![now, actor, "delete", name, &before],
            )?;
            drop_definition_queued_tx(&tx, definition_id, "definition_removed", now)?;
            tx.commit()?;
            self.bump_mutations();
            Ok(())
        })
    }

    /// Enables or disables a registry-owned definition, bumping its revision
    /// and dropping queued runs when disabled.
    pub fn set_enabled(&self, name: &str, enabled: bool) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let (id, mut revision, spec, hash, source): (i64, i64, String, String, String) =
                tx.query_row(
                    "SELECT definition_id,revision,spec,spec_hash,source FROM definitions WHERE name=? AND deleted_us IS NULL",
                    params![name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?;
            if source == SOURCE_CONFIG {
                return Err(StoreError::ReadOnly);
            }
            let now = now_us();
            revision += 1;
            tx.execute(
                "UPDATE definitions SET enabled=?,revision=?,updated_us=? WHERE definition_id=?",
                params![enabled, revision, now, id],
            )?;
            tx.execute(
                "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)",
                params![id, revision, &spec, &hash, "api", now],
            )?;
            let after = format!(r#"{{"enabled":{enabled}}}"#);
            tx.execute(
                "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)",
                params![now, "api", "set_enabled", name, Option::<&str>::None, &after],
            )?;
            if !enabled {
                drop_definition_queued_tx(&tx, id, "definition_disabled", now)?;
            }
            tx.commit()?;
            self.bump_mutations();
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Idempotency
    // -------------------------------------------------------------------------

    /// Looks up a live (24-hour) idempotency reservation.
    pub fn idempotent_run(
        &self,
        principal: &str,
        operation: &str,
        key: &str,
        request_hash: &str,
    ) -> Result<String, StoreError> {
        let cutoff = cutoff_24h_us();
        self.backend.with_writer(|conn| {
            let (run_id, existing_hash): (String, String) = conn.query_row(
                "SELECT run_id,request_hash FROM idempotency WHERE principal=? AND operation=? AND key=? AND created_us>?",
                params![principal, operation, key, cutoff],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            if existing_hash != request_hash {
                return Err(StoreError::IdempotencyConflict);
            }
            Ok(run_id)
        })
    }

    /// Saves a 24-hour idempotency reservation, replacing an expired one or
    /// failing with [`StoreError::IdempotencyKeyExists`] if still live.
    pub fn save_idempotency(
        &self,
        principal: &str,
        operation: &str,
        key: &str,
        request_hash: &str,
        run_id: &str,
    ) -> Result<(), StoreError> {
        let now = Utc::now();
        let now_us = now.timestamp_micros();
        let cutoff = (now - chrono::Duration::hours(24)).timestamp_micros();
        self.backend.with_writer(|conn| {
            let n = conn.execute(
                "INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES(?,?,?,?,?,?)
                 ON CONFLICT(principal,operation,key) DO UPDATE SET request_hash=excluded.request_hash,run_id=excluded.run_id,created_us=excluded.created_us
                 WHERE idempotency.created_us<=?",
                params![principal, operation, key, request_hash, run_id, now_us, cutoff],
            )?;
            if n == 0 {
                return Err(StoreError::IdempotencyKeyExists);
            }
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Runs
    // -------------------------------------------------------------------------

    /// Stores a new run row. Under deferred history sync (ADR-23) it is
    /// committed relaxed.
    pub fn create_run(&self, r: &Run) -> Result<(), StoreError> {
        self.create_run_inner(r, false)
    }

    /// Async hot-path version of [`Store::create_run`]. Routes through the lazy
    /// `"minicrond-meta-writer"` actor for zero-delay opportunistic group
    /// commit under ADR-23 deferred history sync.
    pub async fn create_run_async(&self, r: Arc<Run>) -> Result<(), StoreError> {
        let res = self
            .submit_await(MetaCmdKind::CreateRun {
                run: r,
                synced: false,
            })
            .await;
        if res.is_ok() {
            self.bump_mutations();
        }
        res
    }

    /// Stores a new run row with the configured `FULL` durability (ADR-19
    /// `on_history_unavailable = "skip"` jobs).
    pub fn create_run_synced(&self, r: &Run) -> Result<(), StoreError> {
        self.create_run_inner(r, true)
    }

    /// Async hot-path version of [`Store::create_run_synced`] (ADR-19
    /// `on_history_unavailable = "skip"`). Always commits individually under
    /// configured `FULL` durability.
    pub async fn create_run_synced_async(&self, r: Arc<Run>) -> Result<(), StoreError> {
        let res = self
            .submit_await(MetaCmdKind::CreateRun {
                run: r,
                synced: true,
            })
            .await;
        if res.is_ok() {
            self.bump_mutations();
        }
        res
    }

    fn create_run_inner(&self, r: &Run, synced: bool) -> Result<(), StoreError> {
        self.exec_history(synced, CREATE_RUN_SQL, |stmt| exec_create_run_stmt(stmt, r))?;
        self.bump_mutations();
        Ok(())
    }

    /// Atomically reserves/reuses an idempotency key and creates its run row
    /// under `FULL` durability. Returns `Ok(Some(existing_run_id))` when a
    /// still-live key already won.
    pub fn admit_idempotent_run(
        &self,
        r: &Run,
        principal: &str,
        operation: &str,
        key: &str,
        request_hash: &str,
    ) -> Result<Option<String>, StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            if let Some(existing_id) =
                reserve_idempotency_tx(&tx, principal, operation, key, request_hash)?
            {
                return Ok(Some(existing_id));
            }
            {
                let mut stmt = tx.prepare_cached(CREATE_RUN_SQL)?;
                exec_create_run_stmt(&mut stmt, r)?;
            }
            tx.execute(
                "INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES(?,?,?,?,?,?)",
                params![principal, operation, key, request_hash, &r.id, now_us()],
            )?;
            tx.commit()?;
            self.bump_mutations();
            Ok(None)
        })
    }

    /// Transitions a `pending` run to `running` using a relaxed commit (ADR-18).
    pub fn start_run(
        &self,
        id: &str,
        pid: i32,
        pgid: i32,
        start_id: &str,
        at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        let n = self.relaxed(|conn| {
            let mut stmt = conn.prepare_cached(START_RUN_SQL)?;
            Ok(stmt.execute(params![pid, pgid, start_id, at.timestamp_micros(), id])?)
        })?;
        if n != 1 {
            return Err(StoreError::InvalidTransition);
        }
        Ok(())
    }

    /// Submits a relaxed `pending -> running` transition (ADR-18) to the lazy
    /// `"minicrond-meta-writer"` actor and returns a receiver for its outcome.
    pub fn submit_start_run(
        &self,
        id: String,
        pid: i32,
        pgid: i32,
        start_id: String,
        at: DateTime<Utc>,
    ) -> oneshot::Receiver<Result<(), StoreError>> {
        self.backend.submit(MetaCmdKind::StartRun {
            id,
            pid,
            pgid,
            start_id,
            at_us: at.timestamp_micros(),
        })
    }

    /// Async hot-path version of [`Store::start_run`] (awaits
    /// [`Store::submit_start_run`]).
    pub async fn start_run_async(
        &self,
        id: String,
        pid: i32,
        pgid: i32,
        start_id: String,
        at: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.submit_start_run(id, pid, pgid, start_id, at)
            .await
            .unwrap_or_else(|_| Err(StoreError::Sqlite(SqliteError::Closed)))
    }

    /// Transitions a run to a terminal state without resource usage.
    #[allow(clippy::too_many_arguments)]
    pub fn finish_run(
        &self,
        id: &str,
        status: &str,
        reason: &str,
        code: Option<i32>,
        signal: &str,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
    ) -> Result<(), StoreError> {
        self.finish_run_with_usage(id, status, reason, code, signal, at, bytes, truncated, None)
    }

    /// Transitions a run to a terminal state with optional resource usage.
    /// Under deferred history sync (ADR-23) it is committed relaxed.
    #[allow(clippy::too_many_arguments)]
    pub fn finish_run_with_usage(
        &self,
        id: &str,
        status: &str,
        reason: &str,
        code: Option<i32>,
        signal: &str,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        self.finish_run_inner(
            false, id, status, reason, code, signal, at, bytes, truncated, usage,
        )
    }

    /// Like [`Store::finish_run_with_usage`], always using the configured
    /// `FULL` durability (ADR-19 `on_history_unavailable = "skip"`).
    #[allow(clippy::too_many_arguments)]
    pub fn finish_run_synced(
        &self,
        id: &str,
        status: &str,
        reason: &str,
        code: Option<i32>,
        signal: &str,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        self.finish_run_inner(
            true, id, status, reason, code, signal, at, bytes, truncated, usage,
        )
    }

    /// Async hot-path version of [`Store::finish_run_with_usage`]. Routes
    /// through the lazy `"minicrond-meta-writer"` actor for zero-delay
    /// opportunistic group commit under ADR-23 deferred history sync.
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_run_with_usage_async(
        &self,
        id: String,
        status: String,
        reason: String,
        code: Option<i32>,
        signal: String,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        let res = self
            .submit_await(MetaCmdKind::FinishRun {
                id,
                status,
                reason,
                code,
                signal,
                at_us: at.timestamp_micros(),
                bytes,
                truncated,
                usage,
                synced: false,
            })
            .await;
        if res.is_ok() {
            self.bump_mutations();
        }
        res
    }

    /// Async hot-path version of [`Store::finish_run_synced`] (ADR-19
    /// `on_history_unavailable = "skip"`). Always commits individually under
    /// configured `FULL` durability.
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_run_synced_async(
        &self,
        id: String,
        status: String,
        reason: String,
        code: Option<i32>,
        signal: String,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        let res = self
            .submit_await(MetaCmdKind::FinishRun {
                id,
                status,
                reason,
                code,
                signal,
                at_us: at.timestamp_micros(),
                bytes,
                truncated,
                usage,
                synced: true,
            })
            .await;
        if res.is_ok() {
            self.bump_mutations();
        }
        res
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_run_inner(
        &self,
        synced: bool,
        id: &str,
        status: &str,
        reason: &str,
        code: Option<i32>,
        signal: &str,
        at: DateTime<Utc>,
        bytes: i64,
        truncated: bool,
        usage: Option<ResourceUsage>,
    ) -> Result<(), StoreError> {
        let (user, system, rss) = match usage {
            Some(u) => (Some(u.user_cpu_us), Some(u.system_cpu_us), Some(u.peak_rss_bytes)),
            None => (None, None, None),
        };
        let n = self.exec_history(synced, FINISH_RUN_SQL, |stmt| {
            stmt.execute(params![
                status,
                reason,
                code,
                null_str(signal),
                at.timestamp_micros(),
                bytes,
                truncated,
                user,
                system,
                rss,
                id,
                status,
            ])
        })?;
        if n != 1 {
            return Err(StoreError::InvalidTransition);
        }
        self.bump_mutations();
        Ok(())
    }

    /// Loads one run by ID using the writer connection.
    pub fn run(&self, id: &str) -> Result<Run, StoreError> {
        self.backend.with_writer(|conn| query_run(conn, id))
    }

    /// Loads one run by ID using the read pool.
    pub fn read_run(&self, id: &str) -> Result<Run, StoreError> {
        self.backend.with_reader(|conn| query_run(conn, id))
    }

    /// Loads a scheduled occurrence run by `(definition_id, scheduled_for)`.
    pub fn scheduled_run(
        &self,
        definition_id: i64,
        scheduled_for: DateTime<Utc>,
    ) -> Result<Run, StoreError> {
        self.backend.with_writer(|conn| {
            let sql = format!(
                "{SELECT_RUN_COLUMNS} WHERE definition_id=? AND scheduled_for_us=? AND trigger='schedule'"
            );
            let run = conn.query_row(
                &sql,
                params![definition_id, scheduled_for.timestamp_micros()],
                scan_run,
            )?;
            Ok(run)
        })
    }

    /// Returns the newest scheduled occurrence with a run row of any status,
    /// or `None` if no scheduled runs exist for `definition_id`.
    pub fn last_scheduled_fire(
        &self,
        definition_id: i64,
    ) -> Result<Option<DateTime<Utc>>, StoreError> {
        self.backend.with_writer(|conn| {
            let us: Option<i64> = conn.query_row(
                "SELECT MAX(scheduled_for_us) FROM runs WHERE definition_id=? AND trigger='schedule' AND scheduled_for_us IS NOT NULL",
                params![definition_id],
                |r| r.get(0),
            )?;
            Ok(us.map(dt_from_us))
        })
    }

    /// Lists non-queued active runs (`pending`, `running`) whose processes may
    /// still need orphan cleanup on startup. Predicate matches `idx_runs_active`.
    pub fn recoverable(&self) -> Result<Vec<Run>, StoreError> {
        self.backend.with_writer(|conn| {
            let mut stmt = conn.prepare(
                "SELECT run_id,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,'') FROM runs WHERE status IN ('queued','pending','running') AND status<>'queued'",
            )?;
            let rows = stmt.query_map([], |row| {
                let mut r = Run::default();
                r.id = row.get(0)?;
                r.boot_id = row.get(1)?;
                r.pid = row.get(2)?;
                r.pgid = row.get(3)?;
                r.process_start_id = row.get(4)?;
                Ok(r)
            })?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Marks stranded `pending`, `running`, and orphaned `queued` runs (without
    /// a matching `exec_queue` row) as `interrupted` / `crash_recovery`.
    pub fn recover(&self) -> Result<(), StoreError> {
        let wrote = self.backend.with_writer(|conn| {
            let has_stranded: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE status IN ('queued','pending','running') AND (status<>'queued' OR run_id NOT IN (SELECT run_id FROM exec_queue)))",
                [],
                |r| r.get(0),
            )?;
            if !has_stranded {
                return Ok(false);
            }
            let now = now_us();
            conn.execute(
                "UPDATE runs SET status='interrupted',end_reason='crash_recovery',ended_us=?
                 WHERE status IN ('queued','pending','running') AND (status<>'queued' OR run_id NOT IN (SELECT run_id FROM exec_queue))",
                params![now],
            )?;
            Ok(true)
        })?;
        if wrote {
            self.bump_mutations();
        }
        Ok(())
    }

    /// Lists recent runs for `job` (or all jobs when `job.is_empty()`), clamped
    /// to `1..=500`.
    pub fn runs(&self, job: &str, limit: usize) -> Result<Vec<Run>, StoreError> {
        self.runs_page(job, limit.clamp(1, 500), "", "")
    }

    /// Lists runs in stable newest-first order with cursor pagination (`before`
    /// is the last `run_id` of the previous page) and optional `filter`
    /// (`"failed"`, `"scheduled"`, `"manual"`, `"active"`).
    pub fn runs_page(
        &self,
        job: &str,
        limit: usize,
        before: &str,
        filter: &str,
    ) -> Result<Vec<Run>, StoreError> {
        let limit = limit.clamp(1, 501) as i64;
        self.backend.with_reader(|conn| {
            let mut q = String::from(SELECT_RUN_COLUMNS);
            let mut conditions: Vec<&'static str> = Vec::new();
            let mut args: Vec<rusqlite::types::Value> = Vec::new();

            if !job.is_empty() {
                conditions.push("job=?");
                args.push(job.to_string().into());
            }
            match filter {
                "failed" => conditions.push("status IN ('failed','timeout','interrupted')"),
                "scheduled" => conditions.push("trigger='schedule'"),
                "manual" => conditions.push("trigger='manual'"),
                "active" => conditions.push("status IN ('queued','pending','running')"),
                _ => {}
            }
            if !before.is_empty() {
                let queued: i64 = conn.query_row(
                    "SELECT queued_us FROM runs WHERE run_id=?",
                    params![before],
                    |r| r.get(0),
                )?;
                conditions.push("(queued_us < ? OR (queued_us = ? AND run_id < ?))");
                args.push(queued.into());
                args.push(queued.into());
                args.push(before.to_string().into());
            }
            if !conditions.is_empty() {
                q.push_str(" WHERE ");
                q.push_str(&conditions.join(" AND "));
            }
            q.push_str(" ORDER BY queued_us DESC, run_id DESC LIMIT ?");
            args.push(limit.into());

            let mut stmt = conn.prepare(&q)?;
            let rows = stmt.query_map(params_from_iter(args.iter()), scan_run)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Deletes one terminal run unless protected by a live 24-hour idempotency
    /// key.
    pub fn delete_run(&self, id: &str) -> Result<(), StoreError> {
        let cutoff = cutoff_24h_us();
        self.backend.with_writer(|conn| {
            conn.execute(
                "DELETE FROM runs WHERE run_id=? AND status NOT IN ('pending','running','queued')
                 AND NOT EXISTS (SELECT 1 FROM idempotency WHERE idempotency.run_id=runs.run_id AND created_us>?)",
                params![id, cutoff],
            )?;
            Ok(())
        })
    }

    /// Deletes a batch of terminal runs in one atomic statement with the same
    /// active and idempotency guards as [`Store::delete_run`].
    pub fn delete_runs<S: AsRef<str>>(&self, ids: &[S]) -> Result<(), StoreError> {
        if ids.is_empty() {
            return Ok(());
        }
        let cutoff = cutoff_24h_us();
        self.backend.with_writer(|conn| {
            let mut args: Vec<rusqlite::types::Value> = Vec::with_capacity(ids.len() + 1);
            for id in ids {
                args.push(id.as_ref().to_string().into());
            }
            args.push(cutoff.into());
            let placeholders = placeholders(ids.len());
            let sql = format!(
                "DELETE FROM runs WHERE run_id IN ({placeholders})
                 AND status NOT IN ('pending','running','queued')
                 AND NOT EXISTS (SELECT 1 FROM idempotency WHERE idempotency.run_id=runs.run_id AND created_us>?)"
            );
            conn.execute(&sql, params_from_iter(args.iter()))?;
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Schedule state
    // -------------------------------------------------------------------------

    pub fn schedule_state(&self, definition_id: i64) -> Result<ScheduleState, StoreError> {
        self.backend.with_writer(|conn| {
            let (anchor_us, last_us, next_us, schedule_hash): (
                i64,
                Option<i64>,
                Option<i64>,
                String,
            ) = conn.query_row(
                "SELECT anchor_us,last_fire_us,next_fire_us,schedule_hash FROM schedule_state WHERE definition_id=?",
                params![definition_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            Ok(ScheduleState {
                anchor: dt_from_us(anchor_us),
                last_fire: last_us.map(dt_from_us),
                next_fire: next_us.map(dt_from_us),
                schedule_hash,
            })
        })
    }

    /// Saves schedule state using a relaxed commit when `sync_full && !read_only`
    /// (ADR-18).
    pub fn set_schedule_state(
        &self,
        definition_id: i64,
        hash: &str,
        anchor: DateTime<Utc>,
        last: Option<DateTime<Utc>>,
        next: Option<DateTime<Utc>>,
    ) -> Result<(), StoreError> {
        let last_us = last.map(|t| t.timestamp_micros());
        let next_us = next.map(|t| t.timestamp_micros());
        self.relaxed(|conn| {
            let mut stmt = conn.prepare_cached(SET_SCHEDULE_STATE_SQL)?;
            stmt.execute(params![
                definition_id,
                hash,
                anchor.timestamp_micros(),
                last_us,
                next_us,
            ])?;
            Ok(())
        })
    }

    /// Async hot-path version of [`Store::set_schedule_state`] (ADR-18 relaxed
    /// commit via the lazy `"minicrond-meta-writer"` actor).
    pub async fn set_schedule_state_async(
        &self,
        definition_id: i64,
        hash: String,
        anchor: DateTime<Utc>,
        last: Option<DateTime<Utc>>,
        next: Option<DateTime<Utc>>,
    ) -> Result<(), StoreError> {
        self.submit_await(MetaCmdKind::SetScheduleState {
            definition_id,
            hash,
            anchor_us: anchor.timestamp_micros(),
            last_us: last.map(|t| t.timestamp_micros()),
            next_us: next.map(|t| t.timestamp_micros()),
        })
        .await
    }

    /// Returns `next_fire_at` for one definition, or `Ok(None)` when NULL.
    /// Returns [`StoreError::NotFound`] if no `schedule_state` row exists.
    pub fn schedule_next(&self, definition_id: i64) -> Result<Option<DateTime<Utc>>, StoreError> {
        self.backend.with_writer(|conn| {
            let next_us: Option<i64> = conn.query_row(
                "SELECT next_fire_us FROM schedule_state WHERE definition_id=?",
                params![definition_id],
                |r| r.get(0),
            )?;
            Ok(next_us.map(dt_from_us))
        })
    }

    /// Returns all non-null `next_fire_at` timestamps on the read pool.
    pub fn schedule_next_batch(&self) -> Result<HashMap<i64, DateTime<Utc>>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT definition_id,next_fire_us FROM schedule_state WHERE next_fire_us IS NOT NULL",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))?;
            let mut out = HashMap::new();
            for row in rows {
                let (id, next_us) = row?;
                out.insert(id, dt_from_us(next_us));
            }
            Ok(out)
        })
    }

    // -------------------------------------------------------------------------
    // Durable execution queue (ADR-9, ADR-25)
    // -------------------------------------------------------------------------

    /// Persists `r` (with status `"queued"`) and its `exec_queue` row in one
    /// `FULL` transaction after checking all `lim` bounds. When `unique` is
    /// true, refuses a second queued item for the same definition with
    /// [`StoreError::QueueDuplicate`]. Returns `Ok(Some(replay_id))` when a
    /// live idempotency key already owns a run.
    pub fn enqueue_run(
        &self,
        r: &Run,
        idem: Option<&Idempotency>,
        lim: &QueueLimits,
        unique: bool,
    ) -> Result<Option<String>, StoreError> {
        self.enqueue_run_if(r, idem, lim, unique, || true)
    }

    /// [`Store::enqueue_run`] for a caller that may stop waiting: `may_commit`
    /// is asked once, right before the commit, and `false` rolls the whole
    /// transaction back.
    pub(crate) fn enqueue_run_if(
        &self,
        r: &Run,
        idem: Option<&Idempotency>,
        lim: &QueueLimits,
        unique: bool,
        may_commit: impl FnOnce() -> bool,
    ) -> Result<Option<String>, StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            if let Some(idem) = idem {
                if !idem.key.is_empty() {
                    if let Some(replay) = reserve_idempotency_tx(
                        &tx,
                        &idem.principal,
                        &idem.operation,
                        &idem.key,
                        &idem.request_hash,
                    )? {
                        return Ok(Some(replay));
                    }
                }
            }

            let (depth, bytes): (i64, i64) = tx.query_row(
                "SELECT COUNT(*),COALESCE(SUM(payload_bytes),0) FROM exec_queue",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let per_job: i64 = tx.query_row(
                "SELECT COUNT(*) FROM exec_queue WHERE definition_id=?",
                params![r.definition_id],
                |row| row.get(0),
            )?;
            let size = queue_payload_bytes(r, idem);
            if unique && per_job > 0 {
                return Err(StoreError::QueueDuplicate);
            }
            if depth as usize >= lim.max_items {
                return Err(StoreError::QueueFull);
            }
            if per_job as usize >= lim.max_per_job {
                return Err(StoreError::QueueFull);
            }
            if bytes.saturating_add(size) > lim.max_bytes {
                return Err(StoreError::QueueFull);
            }

            let mut queued = r.clone();
            queued.status = "queued".to_string();
            {
                let mut stmt = tx.prepare_cached(CREATE_RUN_SQL)?;
                exec_create_run_stmt(&mut stmt, &queued)?;
            }
            let now = Utc::now();
            let now_micros = now.timestamp_micros();
            let expires_micros = now_micros.saturating_add(
                i64::try_from(lim.max_age.as_micros()).unwrap_or(i64::MAX),
            );
            tx.execute(
                "INSERT INTO exec_queue(run_id,definition_id,enqueued_us,expires_us,payload_bytes) VALUES(?,?,?,?,?)",
                params![&queued.id, queued.definition_id, now_micros, expires_micros, size],
            )?;
            if let Some(idem) = idem {
                if !idem.key.is_empty() {
                    tx.execute(
                        "INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES(?,?,?,?,?,?)",
                        params![
                            &idem.principal,
                            &idem.operation,
                            &idem.key,
                            &idem.request_hash,
                            &queued.id,
                            now_micros,
                        ],
                    )?;
                }
            }
            if !may_commit() {
                return Err(StoreError::Io(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "enqueue abandoned by its caller",
                )));
            }
            tx.commit()?;
            self.bump_mutations();
            Ok(None)
        })
    }

    /// Reads queue depth, bytes, and oldest enqueue timestamp on the writer.
    pub fn queue_stats(&self) -> Result<QueueStats, StoreError> {
        self.backend.with_writer(|conn| query_queue_stats(conn))
    }

    /// Reads queue depth, bytes, and oldest enqueue timestamp on the read pool.
    pub fn queue_stats_read(&self) -> Result<QueueStats, StoreError> {
        self.backend.with_reader(query_queue_stats)
    }

    /// Returns the earliest expiry of any queued item, or `None` when empty.
    pub fn next_queue_expiry(&self) -> Result<Option<DateTime<Utc>>, StoreError> {
        self.backend.with_writer(|conn| {
            let us: Option<i64> =
                conn.query_row("SELECT MIN(expires_us) FROM exec_queue", [], |r| r.get(0))?;
            Ok(us.map(dt_from_us))
        })
    }

    /// Returns the oldest queued item for each definition, ordered oldest first,
    /// at most `limit` items.
    pub fn queue_heads(&self, limit: usize) -> Result<Vec<QueueItem>, StoreError> {
        self.backend.with_writer(|conn| {
            let mut stmt = conn.prepare(
                "SELECT q.seq,q.run_id,q.definition_id,q.expires_us FROM exec_queue AS q
                 WHERE q.seq=(SELECT MIN(seq) FROM exec_queue WHERE definition_id=q.definition_id)
                 ORDER BY q.seq LIMIT ?",
            )?;
            let rows = stmt.query_map(params![limit as i64], |r| {
                Ok(QueueItem {
                    seq: r.get(0)?,
                    run_id: r.get(1)?,
                    definition_id: r.get(2)?,
                    expires_us: r.get(3)?,
                })
            })?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Transitions a queued run to `pending` and removes its `exec_queue` row
    /// in one `FULL` transaction.
    pub fn dequeue_run(
        &self,
        run_id: &str,
        revision: i64,
        hash: &str,
        boot_id: &str,
    ) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let n = tx.execute(
                "UPDATE runs SET status='pending',revision=?,definition_hash=?,boot_id=? WHERE run_id=? AND status='queued'",
                params![revision, hash, boot_id, run_id],
            )?;
            if n != 1 {
                return Err(StoreError::InvalidTransition);
            }
            tx.execute("DELETE FROM exec_queue WHERE run_id=?", params![run_id])?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Expires up to `limit` queued runs whose `expires_us <= now`, marking
    /// them `skipped`/`queue_expired` and removing them from `exec_queue` in
    /// one transaction.
    pub fn expire_queued(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<String>, StoreError> {
        let now_micros = now.timestamp_micros();
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let ids: Vec<String> = {
                let mut stmt = tx.prepare(
                    "SELECT run_id FROM exec_queue WHERE expires_us<=? ORDER BY expires_us LIMIT ?",
                )?;
                let rows = stmt.query_map(params![now_micros, limit as i64], |r| r.get(0))?;
                let mut list = Vec::new();
                for row in rows {
                    list.push(row?);
                }
                list
            };
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            let in_clause = placeholders(ids.len());
            let mut update_args: Vec<rusqlite::types::Value> = Vec::with_capacity(ids.len() + 1);
            update_args.push(now_micros.into());
            for id in &ids {
                update_args.push(id.clone().into());
            }
            let update_sql = format!(
                "UPDATE runs SET status='skipped',end_reason='queue_expired',ended_us=? WHERE status='queued' AND run_id IN ({in_clause})"
            );
            tx.execute(&update_sql, params_from_iter(update_args.iter()))?;
            let delete_sql = format!("DELETE FROM exec_queue WHERE run_id IN ({in_clause})");
            tx.execute(&delete_sql, params_from_iter(update_args[1..].iter()))?;
            tx.commit()?;
            Ok(ids)
        })
    }

    /// Ends one queued run as `skipped` with `reason` and removes its queue row.
    pub fn drop_queued(
        &self,
        run_id: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.end_queued(run_id, "skipped", reason, now)
    }

    /// Ends one queued run at operator request as `stopped` / `queue_cancelled`.
    pub fn cancel_queued(&self, run_id: &str, now: DateTime<Utc>) -> Result<(), StoreError> {
        self.end_queued(run_id, "stopped", "queue_cancelled", now)
    }

    fn end_queued(
        &self,
        run_id: &str,
        status: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let n = tx.execute(
                "UPDATE runs SET status=?,end_reason=?,ended_us=? WHERE run_id=? AND status='queued'",
                params![status, reason, now.timestamp_micros(), run_id],
            )?;
            tx.execute("DELETE FROM exec_queue WHERE run_id=?", params![run_id])?;
            tx.commit()?;
            if n != 1 {
                return Err(StoreError::InvalidTransition);
            }
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Alert channels & delivery observations (ADR-13)
    // -------------------------------------------------------------------------

    /// Lists all configured alert channels (including literal `bot_token`;
    /// callers must use [`AlertChannel::redacted`] for public responses).
    pub fn alert_channels(&self) -> Result<Vec<AlertChannel>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT name,type,bot_token,chat_id,disable_notification,batch_window,notify_on FROM alert_channels ORDER BY name",
            )?;
            let rows = stmt.query_map([], scan_alert_channel)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Loads one alert channel by name (including literal `bot_token`).
    pub fn alert_channel(&self, name: &str) -> Result<AlertChannel, StoreError> {
        self.backend.with_reader(|conn| {
            let ch = conn.query_row(
                "SELECT name,type,bot_token,chat_id,disable_notification,batch_window,notify_on FROM alert_channels WHERE name=?",
                params![name],
                scan_alert_channel,
            )?;
            Ok(ch)
        })
    }

    /// Creates or updates an alert channel, preserving an existing `bot_token`
    /// when blank on edit, enforcing [`MAX_ALERT_CHANNELS`], and recording a
    /// redacted audit entry.
    pub fn put_alert_channel(&self, mut ch: AlertChannel, actor: &str) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let existing_token: Option<String> = tx
                .query_row(
                    "SELECT bot_token FROM alert_channels WHERE name=?",
                    params![&ch.name],
                    |r| r.get(0),
                )
                .optional()?;
            if existing_token.is_none() {
                let count: i64 =
                    tx.query_row("SELECT COUNT(*) FROM alert_channels", [], |r| r.get(0))?;
                if count as usize >= MAX_ALERT_CHANNELS {
                    return Err(StoreError::AlertChannelLimit);
                }
            }
            if ch.bot_token.is_empty() {
                if let Some(tok) = existing_token {
                    ch.bot_token = tok;
                }
            }
            ch.normalize()?;
            let notify_csv = ch.notify_on.join(",");
            tx.execute(
                "INSERT INTO alert_channels(name,type,bot_token,chat_id,disable_notification,batch_window,notify_on) VALUES(?,?,?,?,?,?,?)
                 ON CONFLICT(name) DO UPDATE SET type=excluded.type,bot_token=excluded.bot_token,chat_id=excluded.chat_id,disable_notification=excluded.disable_notification,batch_window=excluded.batch_window,notify_on=excluded.notify_on",
                params![
                    &ch.name,
                    &ch.channel_type,
                    &ch.bot_token,
                    &ch.chat_id,
                    ch.disable_notification,
                    ch.batch_window,
                    &notify_csv,
                ],
            )?;
            let safe = to_go_json_string(&ch.redacted())?;
            tx.execute(
                "INSERT INTO audit(at_us,actor,action,target,after) VALUES(?,?,?,?,?)",
                params![now_us(), actor, "save_alert_channel", &ch.name, &safe],
            )?;
            tx.commit()?;
            self.bump_mutations();
            Ok(())
        })
    }

    /// Atomically removes an alert channel and optionally strips references
    /// from registry-owned definitions. Refuses config-owned references with
    /// [`StoreError::ReadOnly`] and rolls back without partial changes.
    pub fn delete_alert_channel(
        &self,
        name: &str,
        remove_references: bool,
        actor: &str,
    ) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let _: i64 = tx.query_row(
                "SELECT 1 FROM alert_channels WHERE name=?",
                params![name],
                |r| r.get(0),
            )?;

            let changes: Vec<(Definition, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT definition_id,revision,spec,source,enabled FROM definitions WHERE deleted_us IS NULL ORDER BY name",
                )?;
                let rows = stmt.query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, bool>(4)?,
                    ))
                })?;
                let mut list = Vec::new();
                for row in rows {
                    let (id, revision, raw, source, enabled) = row?;
                    let mut d: Definition = serde_json::from_str(&raw)?;
                    let has_ref = d
                        .alerts
                        .as_ref()
                        .is_some_and(|alerts| alerts.iter().any(|a| a == name));
                    if !has_ref {
                        continue;
                    }
                    if !remove_references {
                        return Err(StoreError::AlertChannelReferenced);
                    }
                    if source == SOURCE_CONFIG {
                        return Err(StoreError::ReadOnly);
                    }
                    d.id = id;
                    d.revision = revision;
                    d.source = source;
                    d.enabled = Some(enabled);
                    if let Some(alerts) = &mut d.alerts {
                        alerts.retain(|v| v != name);
                    }
                    list.push((d, raw));
                }
                list
            };

            let now = now_us();
            for (d, before) in changes {
                let (bytes, hash) = canonical_definition(&d)?;
                let spec_str = String::from_utf8(bytes).expect("canonical JSON is valid UTF-8");
                let revision = d.revision + 1;
                tx.execute(
                    "UPDATE definitions SET spec=?,spec_hash=?,revision=?,updated_us=? WHERE definition_id=?",
                    params![&spec_str, &hash, revision, now, d.id],
                )?;
                tx.execute(
                    "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)",
                    params![d.id, revision, &spec_str, &hash, actor, now],
                )?;
                tx.execute(
                    "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)",
                    params![
                        now,
                        actor,
                        "remove_alert_reference",
                        &d.name,
                        &before,
                        &spec_str,
                    ],
                )?;
            }

            tx.execute("DELETE FROM alert_channels WHERE name=?", params![name])?;
            tx.execute(
                "INSERT INTO audit(at_us,actor,action,target) VALUES(?,?,?,?)",
                params![now, actor, "delete_alert_channel", name],
            )?;
            tx.commit()?;
            self.bump_mutations();
            Ok(())
        })
    }

    /// Records a single alert delivery observation.
    pub fn record_alert(
        &self,
        run_id: &str,
        channel: &str,
        status: &str,
        attempts: i32,
        last_error: &str,
    ) -> Result<(), StoreError> {
        let now = now_us();
        self.backend.with_writer(|conn| {
            conn.execute(
                RECORD_ALERT_SQL,
                params![run_id, channel, status, attempts, last_error, now],
            )?;
            Ok(())
        })
    }

    /// Applies a batch of alert delivery observations atomically in order.
    pub fn record_alerts(&self, updates: &[AlertUpdate]) -> Result<(), StoreError> {
        if updates.is_empty() {
            return Ok(());
        }
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            {
                let mut stmt = tx.prepare_cached(RECORD_ALERT_SQL)?;
                let now = now_us();
                for u in updates {
                    stmt.execute(params![
                        &u.run_id,
                        &u.channel,
                        &u.status,
                        u.attempts,
                        &u.last_error,
                        u.stamp(now),
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Records observations for runs that already exist in `runs`, returning
    /// updates for missing runs in order so the caller can retry once deferred
    /// run rows land (ADR-16).
    pub fn record_alerts_for_stored_runs(
        &self,
        updates: &[AlertUpdate],
    ) -> Result<Vec<AlertUpdate>, StoreError> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            let mut missing = Vec::new();
            let mut stored: HashMap<&str, bool> = HashMap::new();
            {
                let mut check_stmt = tx.prepare_cached("SELECT 1 FROM runs WHERE run_id=?")?;
                let mut rec_stmt = tx.prepare_cached(RECORD_ALERT_SQL)?;
                let now = now_us();
                for u in updates {
                    let ok = match stored.get(u.run_id.as_str()) {
                        Some(&ok) => ok,
                        None => {
                            let exists = check_stmt
                                .query_row(params![&u.run_id], |r| r.get::<_, i64>(0))
                                .optional()?
                                .is_some();
                            stored.insert(u.run_id.as_str(), exists);
                            exists
                        }
                    };
                    if !ok {
                        missing.push(u.clone());
                        continue;
                    }
                    rec_stmt.execute(params![
                        &u.run_id,
                        &u.channel,
                        &u.status,
                        u.attempts,
                        &u.last_error,
                        u.stamp(now),
                    ])?;
                }
            }
            tx.commit()?;
            Ok(missing)
        })
    }

    /// Marks in-memory alert deliveries stranded by a restart as `interrupted`.
    pub fn interrupt_alerts(&self) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            let has_stranded: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM alert_deliveries WHERE status IN ('queued','sending'))",
                [],
                |r| r.get(0),
            )?;
            if !has_stranded {
                return Ok(());
            }
            let now = now_us();
            conn.execute(
                "UPDATE alert_deliveries SET status='interrupted',last_error='daemon restarted before delivery completed',updated_us=? WHERE status IN ('queued','sending')",
                params![now],
            )?;
            Ok(())
        })
    }

    /// Lists alert delivery observations for `run_id` ordered by channel name.
    pub fn run_alerts(&self, run_id: &str) -> Result<Vec<AlertDelivery>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT channel,status,attempts,last_error,updated_us FROM alert_deliveries WHERE run_id=? ORDER BY channel",
            )?;
            let rows = stmt.query_map(params![run_id], |r| {
                let last: Option<String> = r.get(3)?;
                let updated: i64 = r.get(4)?;
                Ok(AlertDelivery {
                    channel: r.get(0)?,
                    status: r.get(1)?,
                    attempts: r.get(2)?,
                    last_error: last.unwrap_or_default(),
                    updated_at: dt_from_us(updated),
                })
            })?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Counts alert delivery rows grouped by status on the read pool.
    pub fn alert_metrics(&self) -> Result<HashMap<String, i64>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt =
                conn.prepare("SELECT status,count(*) FROM alert_deliveries GROUP BY status")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            let mut counts = HashMap::new();
            for row in rows {
                let (status, count) = row?;
                counts.insert(status, count);
            }
            Ok(counts)
        })
    }

    // -------------------------------------------------------------------------
    // Worker exhaustion state (ADR-14)
    // -------------------------------------------------------------------------

    /// Persists worker exhaustion state in `meta` guarded by exact
    /// `(definition_id, revision, deleted_us IS NULL)`. Returns
    /// [`StoreError::RevisionConflict`] if the definition was edited or deleted.
    pub fn save_worker_exhaustion(
        &self,
        def: &Definition,
        outcome: &WorkerExhaustion,
    ) -> Result<(), StoreError> {
        let encoded = to_go_json_string(outcome)?;
        let key = format!("{WORKER_STATE_PREFIX}{}", def.id);
        self.backend.with_writer(|conn| {
            let n = conn.execute(
                "INSERT INTO meta(key,value)
                 SELECT ?,? FROM definitions WHERE definition_id=? AND revision=? AND deleted_us IS NULL
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![&key, &encoded, def.id, def.revision],
            )?;
            if n == 0 {
                return Err(StoreError::RevisionConflict);
            }
            Ok(())
        })
    }

    /// Clears durable worker exhaustion for one worker name, or for all workers
    /// when `name.is_empty()` (explicit reload).
    pub fn clear_worker_exhaustion(&self, name: &str) -> Result<(), StoreError> {
        self.backend.with_writer(|conn| {
            if name.is_empty() {
                conn.execute(
                    "DELETE FROM meta WHERE substr(key,1,?)=?",
                    params![WORKER_STATE_PREFIX.len() as i64, WORKER_STATE_PREFIX],
                )?;
            } else {
                conn.execute(
                    "DELETE FROM meta WHERE key IN (SELECT ? || definition_id FROM definitions WHERE name=?)",
                    params![WORKER_STATE_PREFIX, name],
                )?;
            }
            Ok(())
        })
    }

    /// Reads current worker exhaustion records whose saved revision matches the
    /// live worker definition revision.
    pub fn worker_exhaustions(&self) -> Result<HashMap<String, WorkerExhaustion>, StoreError> {
        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT d.name,d.revision,m.value FROM definitions d JOIN meta m ON m.key=? || d.definition_id WHERE d.kind='worker' AND d.deleted_us IS NULL",
            )?;
            let rows = stmt.query_map(params![WORKER_STATE_PREFIX], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            let mut result = HashMap::new();
            for row in rows {
                let (name, revision, value) = row?;
                let state: WorkerExhaustion = serde_json::from_str(&value)?;
                if state.revision == revision {
                    result.insert(name, state);
                }
            }
            Ok(result)
        })
    }

    // -------------------------------------------------------------------------
    // Retention & maintenance
    // -------------------------------------------------------------------------

    /// Returns at most `limit` retention-eligible runs after `cursor`.
    /// Always protects the newest terminal run and any run referenced by a
    /// live 24-hour idempotency key. Runs on the read pool.
    pub fn retention_candidates(
        &self,
        definition_id: i64,
        keep: usize,
        older_than: Option<DateTime<Utc>>,
        cursor: Option<&RetentionCandidate>,
        limit: usize,
    ) -> Result<Vec<RetentionCandidate>, StoreError> {
        if limit == 0 {
            return Err(StoreError::InvalidInput(
                "retention page limit must be positive".into(),
            ));
        }
        let count_enabled = keep > 0;
        let boundary_offset = (keep.max(1) - 1) as i64;
        let age_enabled = older_than.is_some();
        let older_than_us = older_than.map(|t| t.timestamp_micros()).unwrap_or(0);
        let idem_cutoff_us = cutoff_24h_us();
        let (after, sort_us, id) = match cursor {
            Some(c) => (1i64, c.sort_us, c.id.as_str()),
            None => (0i64, 0i64, ""),
        };

        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "WITH newest AS (
 SELECT run_id FROM runs WHERE definition_id=? AND status IN ('succeeded','failed','timeout','stopped','interrupted','skipped','missed')
 ORDER BY COALESCE(ended_us,queued_us) DESC, run_id DESC LIMIT 1
), boundary AS MATERIALIZED (
 SELECT COALESCE(ended_us,queued_us) AS sort_us,run_id FROM runs
 WHERE definition_id=? AND status IN ('succeeded','failed','timeout','stopped','interrupted','skipped','missed')
 ORDER BY sort_us DESC,run_id DESC LIMIT 1 OFFSET ?
)
SELECT r.run_id,COALESCE(r.ended_us,r.queued_us) AS sort_us FROM runs AS r
WHERE r.definition_id=? AND r.status IN ('succeeded','failed','timeout','stopped','interrupted','skipped','missed')
 AND r.run_id NOT IN (SELECT run_id FROM newest)
 AND ((? AND EXISTS (SELECT 1 FROM boundary AS b WHERE b.sort_us>COALESCE(r.ended_us,r.queued_us)
      OR (b.sort_us=COALESCE(r.ended_us,r.queued_us) AND b.run_id>r.run_id)))
      OR (? AND r.ended_us IS NOT NULL AND r.ended_us<?))
 AND NOT EXISTS (SELECT 1 FROM idempotency AS i WHERE i.run_id=r.run_id AND i.created_us>?)
 AND (?=0 OR sort_us<? OR (sort_us=? AND r.run_id<?))
ORDER BY sort_us DESC,r.run_id DESC LIMIT ?",
            )?;
            let rows = stmt.query_map(
                params![
                    definition_id,
                    definition_id,
                    boundary_offset,
                    definition_id,
                    count_enabled,
                    age_enabled,
                    older_than_us,
                    idem_cutoff_us,
                    after,
                    sort_us,
                    sort_us,
                    id,
                    limit as i64,
                ],
                |r| {
                    Ok(RetentionCandidate {
                        id: r.get(0)?,
                        sort_us: r.get(1)?,
                    })
                },
            )?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row?);
            }
            Ok(out)
        })
    }

    /// Removes expired idempotency keys and bounds `audit` (`audit_keep` newest
    /// rows) and `definition_revisions` (100 newest revisions per definition).
    pub fn prune_metadata(&self, audit_keep: usize) -> Result<(), StoreError> {
        let cutoff = cutoff_24h_us();
        self.backend.with_writer(|conn| {
            let tx = begin_immediate(conn)?;
            tx.execute(
                "DELETE FROM idempotency WHERE created_us<=?",
                params![cutoff],
            )?;
            tx.execute(
                "DELETE FROM audit WHERE id <= (SELECT id FROM audit ORDER BY id DESC LIMIT 1 OFFSET ?)",
                params![audit_keep as i64],
            )?;
            tx.execute(
                "DELETE FROM definition_revisions WHERE (definition_id,revision) NOT IN (
                 SELECT definition_id,revision FROM (SELECT definition_id,revision,ROW_NUMBER() OVER (PARTITION BY definition_id ORDER BY revision DESC) AS n FROM definition_revisions) WHERE n<=100)",
                [],
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    // -------------------------------------------------------------------------
    // Metrics
    // -------------------------------------------------------------------------

    /// Computes windowed run metrics, difference-array active/queued buckets,
    /// per-job breakdown, and exact p50/p95 durations on the read pool.
    pub fn run_metrics(
        &self,
        since: DateTime<Utc>,
        now: DateTime<Utc>,
        buckets: usize,
    ) -> Result<RunMetrics, StoreError> {
        let buckets = buckets.clamp(1, 288);
        let mut out = RunMetrics {
            buckets: vec![RunMetricBucket::default(); buckets],
            ..RunMetrics::default()
        };

        #[derive(Clone, Copy)]
        struct DurationSample {
            value: i64,
            job: i32,
            bucket: i16,
        }

        let start_us = since.timestamp_micros();
        let end_us = now.timestamp_micros();
        let window_us = (end_us - start_us).max(1);

        let bucket_index = |us: i64| -> usize {
            let raw = ((us - start_us) as i128 * buckets as i128) / window_us as i128;
            raw.clamp(0, (buckets - 1) as i128) as usize
        };
        let bucket_sample = |i: usize| -> i64 {
            start_us
                + ((i as i128 * window_us as i128) / buckets as i128) as i64
                + (window_us / buckets as i64) / 2
        };
        let add_interval = |diff: &mut [isize], from: i64, until: i64| {
            let first = partition_point_usize(buckets, |i| bucket_sample(i) < from);
            let last = partition_point_usize(buckets, |i| bucket_sample(i) < until);
            if first < last {
                diff[first] += 1;
                diff[last] -= 1;
            }
        };

        let mut samples: Vec<DurationSample> = Vec::new();
        let mut duration_count: usize = 0;
        let mut jobs: Vec<RunJobMetrics> = Vec::new();
        let mut job_duration_counts: Vec<usize> = Vec::new();
        let mut bucket_duration_counts = vec![0usize; buckets];
        let mut queued_diff = vec![0isize; buckets + 1];
        let mut active_diff = vec![0isize; buckets + 1];
        let mut job_stats: HashMap<String, i32> = HashMap::new();

        self.backend.with_reader(|conn| {
            let mut stmt = conn.prepare(
                "SELECT job,status,queued_us,started_us,ended_us FROM runs WHERE queued_us>=? OR ended_us>=? OR status IN ('queued','pending','running')",
            )?;
            let mut rows = stmt.query(params![start_us, start_us])?;
            while let Some(row) = rows.next()? {
                let job: String = row.get(0)?;
                let status: String = row.get(1)?;
                let queued_us: i64 = row.get(2)?;
                let started: Option<i64> = row.get(3)?;
                let ended: Option<i64> = row.get(4)?;

                let has_duration = match (started, ended) {
                    (Some(s), Some(e)) => e >= s,
                    _ => false,
                };
                let mut sample = DurationSample {
                    value: if has_duration {
                        (ended.unwrap() - started.unwrap()) / 1000
                    } else {
                        0
                    },
                    job: -1,
                    bucket: -1,
                };

                let is_failed = matches!(status.as_str(), "failed" | "timeout" | "interrupted");
                let is_active = matches!(status.as_str(), "queued" | "pending" | "running");

                let queued_in_window = queued_us >= start_us && queued_us <= end_us;
                if queued_in_window {
                    out.total += 1;
                    let idx = get_or_insert_job(
                        &mut job_stats,
                        &mut jobs,
                        &mut job_duration_counts,
                        &job,
                    );
                    let entry = &mut jobs[idx as usize];
                    entry.total += 1;
                    if status == "succeeded" {
                        out.succeeded += 1;
                        entry.succeeded += 1;
                    } else if is_failed {
                        out.failed += 1;
                        entry.failed += 1;
                    }
                    if has_duration {
                        sample.job = idx;
                        duration_count += 1;
                        job_duration_counts[idx as usize] += 1;
                    }
                }
                if is_active {
                    let idx = get_or_insert_job(
                        &mut job_stats,
                        &mut jobs,
                        &mut job_duration_counts,
                        &job,
                    );
                    jobs[idx as usize].active += 1;
                    if status == "pending" || status == "queued" {
                        out.queued += 1;
                    } else {
                        out.active += 1;
                    }
                }
                if let Some(ended_val) = ended {
                    if ended_val >= start_us && ended_val <= end_us {
                        let index = bucket_index(ended_val);
                        if status == "succeeded" {
                            out.buckets[index].success += 1;
                        } else if is_failed {
                            out.buckets[index].failure += 1;
                        }
                        if has_duration {
                            sample.bucket = index as i16;
                            bucket_duration_counts[index] += 1;
                        }
                    }
                }
                if sample.job >= 0 || sample.bucket >= 0 {
                    samples.push(sample);
                }

                let mut ended_bound = end_us.saturating_add(1);
                if let Some(e) = ended {
                    if e < ended_bound {
                        ended_bound = e;
                    }
                }
                let mut queued_until = ended_bound;
                if let Some(s) = started {
                    if s < queued_until {
                        queued_until = s;
                    }
                }
                add_interval(&mut queued_diff, queued_us, queued_until);
                if let Some(s) = started {
                    add_interval(&mut active_diff, s, ended_bound);
                }
            }
            Ok(())
        })?;

        let mut queued_now: isize = 0;
        let mut active_now: isize = 0;
        for i in 0..buckets {
            queued_now += queued_diff[i];
            active_now += active_diff[i];
            out.buckets[i].queued = queued_now.max(0) as usize;
            out.buckets[i].active = active_now.max(0) as usize;
        }

        samples.sort_unstable_by_key(|s| s.value);

        let global_ranks = percentile_ranks(duration_count);
        let mut global_seen = 0usize;
        let mut job_seen = vec![0usize; jobs.len()];
        let job_ranks: Vec<Option<(usize, usize)>> = job_duration_counts
            .iter()
            .map(|&c| percentile_ranks(c))
            .collect();
        let mut bucket_seen = vec![0usize; buckets];
        let bucket_ranks: Vec<Option<(usize, usize)>> = bucket_duration_counts
            .iter()
            .map(|&c| percentile_ranks(c))
            .collect();

        for sample in &samples {
            if sample.job >= 0 {
                if let Some((p50, p95)) = global_ranks {
                    if global_seen == p50 {
                        out.duration_p50_ms = Some(sample.value);
                    }
                    if global_seen == p95 {
                        out.duration_p95_ms = Some(sample.value);
                    }
                }
                global_seen += 1;

                let idx = sample.job as usize;
                if let Some((p50, p95)) = job_ranks[idx] {
                    if job_seen[idx] == p50 {
                        jobs[idx].duration_p50_ms = Some(sample.value);
                    }
                    if job_seen[idx] == p95 {
                        jobs[idx].duration_p95_ms = Some(sample.value);
                    }
                }
                job_seen[idx] += 1;
            }
            if sample.bucket >= 0 {
                let idx = sample.bucket as usize;
                if let Some((p50, p95)) = bucket_ranks[idx] {
                    if bucket_seen[idx] == p50 {
                        out.buckets[idx].duration_p50_ms = Some(sample.value);
                    }
                    if bucket_seen[idx] == p95 {
                        out.buckets[idx].duration_p95_ms = Some(sample.value);
                    }
                }
                bucket_seen[idx] += 1;
            }
        }

        jobs.sort_by(|a, b| b.total.cmp(&a.total).then_with(|| a.name.cmp(&b.name)));
        out.jobs = jobs;
        Ok(out)
    }

    #[cfg(test)]
    pub(crate) fn set_history_sync_interval(&self, interval: Duration) {
        if let Backend::ReadWrite { meta, .. } = self.backend.as_ref() {
            meta.mu.lock().interval = interval;
        }
    }

    #[cfg(test)]
    pub(crate) fn set_meta_idle_timeout(&self, timeout: Duration) {
        if let Backend::ReadWrite { meta, .. } = self.backend.as_ref() {
            meta.mu.lock().idle_timeout = timeout;
        }
    }

    #[cfg(test)]
    pub(crate) fn meta_writer_running(&self) -> bool {
        match self.backend.as_ref() {
            Backend::ReadWrite { meta, .. } => meta.mu.lock().thread_running,
            Backend::ReadOnly { .. } => false,
        }
    }
}

// -----------------------------------------------------------------------------
// Private helpers
// -----------------------------------------------------------------------------

fn open_read_only(
    path: &Path,
    profile: Profile,
    cause: StoreError,
) -> Result<Arc<Store>, StoreError> {
    if std::fs::metadata(path).is_err() {
        return Err(cause);
    }
    let reader = match ReaderPool::open_immutable_with_profile(path, profile) {
        Ok(r) => r,
        Err(_) => return Err(cause),
    };
    let check = reader.with_conn(|conn| {
        sqlite::check_schema(conn, "metadata", APPLICATION_ID, SCHEMA_VERSION)
    });
    if let Err(err) = check {
        reader.close();
        if let SqliteError::UnsupportedSchema(msg) = err {
            return Err(StoreError::UnsupportedSchema(msg));
        }
        return Err(cause);
    }
    log_warn!(
        "metadata database opened read-only: it cannot be opened for writing (read-only or full volume); jobs and workers run, history is not stored until a restart",
        "path" => path.display(),
        "cause" => cause,
    );
    Ok(Arc::new(Store {
        backend: Arc::new(Backend::ReadOnly { reader }),
        read_only: true,
        sync_full: false,
        mutations_seq: AtomicU64::new(0),
    }))
}

fn init_schema(writer: &WriterPool) -> Result<(), StoreError> {
    writer.with_conn(|conn| {
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            conn.execute_batch("PRAGMA journal_mode=WAL")?;
        }
        sqlite::ensure_schema(conn, "metadata", APPLICATION_ID, SCHEMA_VERSION, SCHEMA)?;
        let has_legacy_idx: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_runs_definition_terminal')",
            [],
            |r| r.get(0),
        )?;
        if has_legacy_idx {
            if let Err(err) = conn.execute_batch("DROP INDEX IF EXISTS idx_runs_definition_terminal")
            {
                log_warn!(
                    "dropping an unused metadata index failed; it is retried at the next start",
                    "error" => err,
                );
            }
        }
        Ok(())
    })
}

/// Removes group and other permission bits without adding owner bits and
/// without calling chmod when already private (so `0o500` read-only directories
/// succeed without error).
#[cfg(unix)]
fn make_private(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let meta = std::fs::metadata(path)?;
    let perm = meta.permissions().mode() & 0o777;
    if perm & 0o077 == 0 {
        return Ok(());
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(perm & !0o077))
}

#[cfg(not(unix))]
fn make_private(_path: &Path) -> io::Result<()> {
    Ok(())
}

fn now_us() -> i64 {
    Utc::now().timestamp_micros()
}

fn cutoff_24h_us() -> i64 {
    (Utc::now() - chrono::Duration::hours(24)).timestamp_micros()
}

fn dt_from_us(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or_else(crate::model::zero_utc)
}

fn null_str(s: &str) -> Option<&str> {
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

fn placeholders(n: usize) -> String {
    let mut s = String::with_capacity(n.saturating_mul(2));
    for i in 0..n {
        if i > 0 {
            s.push(',');
        }
        s.push('?');
    }
    s
}

fn query_definitions(conn: &Connection) -> Result<Vec<Definition>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT definition_id,spec,revision,enabled,source FROM definitions WHERE deleted_us IS NULL ORDER BY name",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, bool>(3)?,
            row.get::<_, String>(4)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (id, raw, revision, enabled, source) = row?;
        let mut d: Definition = serde_json::from_str(&raw)?;
        d.id = id;
        d.revision = revision;
        d.source = source;
        d.enabled = Some(enabled);
        out.push(d);
    }
    Ok(out)
}

fn query_definition(conn: &Connection, name: &str) -> Result<(Definition, String), StoreError> {
    let (id, raw, hash, revision, enabled, source): (i64, String, String, i64, bool, String) =
        conn.query_row(
            "SELECT definition_id,spec,spec_hash,revision,enabled,source FROM definitions WHERE name=? AND deleted_us IS NULL",
            params![name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )?;
    let mut d: Definition = serde_json::from_str(&raw)?;
    d.id = id;
    d.revision = revision;
    d.source = source;
    d.enabled = Some(enabled);
    Ok((d, hash))
}

fn query_run(conn: &Connection, id: &str) -> Result<Run, StoreError> {
    let sql = format!("{SELECT_RUN_COLUMNS} WHERE run_id=?");
    let run = conn.query_row(&sql, params![id], scan_run)?;
    Ok(run)
}

fn exec_create_run_stmt(stmt: &mut Statement<'_>, r: &Run) -> rusqlite::Result<usize> {
    stmt.execute(params![
        &r.id,
        r.definition_id,
        &r.job,
        &r.kind,
        r.revision,
        &r.definition_hash,
        &r.status,
        null_str(&r.end_reason),
        &r.trigger,
        r.attempt,
        null_str(&r.parent_run_id),
        r.scheduled_for.map(|t| t.timestamp_micros()),
        r.missed_count,
        &r.boot_id,
        r.queued_at.timestamp_micros(),
        r.ended_at.map(|t| t.timestamp_micros()),
        &r.log_ref,
    ])
}

fn scan_run(row: &Row<'_>) -> rusqlite::Result<Run> {
    let mut r = Run::default();
    r.id = row.get(0)?;
    r.definition_id = row.get(1)?;
    r.job = row.get(2)?;
    r.kind = row.get(3)?;
    r.revision = row.get(4)?;
    r.definition_hash = row.get(5)?;
    r.status = row.get(6)?;
    r.end_reason = row.get(7)?;
    r.trigger = row.get(8)?;
    r.attempt = row.get(9)?;
    r.parent_run_id = row.get(10)?;
    let scheduled: Option<i64> = row.get(11)?;
    r.missed_count = row.get(12)?;
    r.boot_id = row.get(13)?;
    r.pid = row.get(14)?;
    r.pgid = row.get(15)?;
    r.process_start_id = row.get(16)?;
    r.exit_code = row.get(17)?;
    r.signal = row.get(18)?;
    let queued: i64 = row.get(19)?;
    let started: Option<i64> = row.get(20)?;
    let ended: Option<i64> = row.get(21)?;
    r.log_ref = row.get(22)?;
    r.log_bytes = row.get(23)?;
    r.log_truncated = row.get(24)?;
    let user: Option<i64> = row.get(25)?;
    let system: Option<i64> = row.get(26)?;
    let rss: Option<i64> = row.get(27)?;

    if let (Some(user_cpu_us), Some(system_cpu_us), Some(peak_rss_bytes)) = (user, system, rss) {
        r.resource_usage = Some(ResourceUsage {
            user_cpu_us,
            system_cpu_us,
            peak_rss_bytes,
        });
    }
    r.queued_at = dt_from_us(queued);
    r.scheduled_for = scheduled.map(dt_from_us);
    r.started_at = started.map(dt_from_us);
    r.ended_at = ended.map(dt_from_us);
    Ok(r)
}

fn scan_alert_channel(row: &Row<'_>) -> rusqlite::Result<AlertChannel> {
    let notify: String = row.get(6)?;
    let notify_on = if notify.is_empty() {
        Vec::new()
    } else {
        notify.split(',').map(String::from).collect()
    };
    Ok(AlertChannel {
        name: row.get(0)?,
        channel_type: row.get(1)?,
        bot_token: row.get(2)?,
        has_bot_token: false,
        chat_id: row.get(3)?,
        disable_notification: row.get(4)?,
        batch_window: row.get(5)?,
        notify_on,
    })
}

fn query_queue_stats(conn: &Connection) -> Result<QueueStats, StoreError> {
    let (depth, bytes, oldest): (i64, i64, Option<i64>) = conn.query_row(
        "SELECT COUNT(*),COALESCE(SUM(payload_bytes),0),MIN(enqueued_us) FROM exec_queue",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    Ok(QueueStats {
        depth: depth.max(0) as usize,
        bytes,
        oldest_us: oldest.unwrap_or(0),
    })
}

fn reserve_idempotency_tx(
    tx: &Transaction<'_>,
    principal: &str,
    operation: &str,
    key: &str,
    request_hash: &str,
) -> Result<Option<String>, StoreError> {
    let cutoff = cutoff_24h_us();
    let existing: Option<(String, String, i64)> = tx
        .query_row(
            "SELECT run_id,request_hash,created_us FROM idempotency WHERE principal=? AND operation=? AND key=?",
            params![principal, operation, key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if let Some((existing_id, existing_hash, created)) = existing {
        if created > cutoff {
            if existing_hash != request_hash {
                return Err(StoreError::IdempotencyConflict);
            }
            return Ok(Some(existing_id));
        }
        tx.execute(
            "DELETE FROM idempotency WHERE principal=? AND operation=? AND key=?",
            params![principal, operation, key],
        )?;
    }
    Ok(None)
}

fn drop_definition_queued_tx(
    tx: &Transaction<'_>,
    definition_id: i64,
    reason: &str,
    now_micros: i64,
) -> Result<(), StoreError> {
    tx.execute(
        "UPDATE runs SET status='skipped',end_reason=?,ended_us=? WHERE status='queued' AND run_id IN (SELECT run_id FROM exec_queue WHERE definition_id=?)",
        params![reason, now_micros, definition_id],
    )?;
    tx.execute(
        "DELETE FROM exec_queue WHERE definition_id=?",
        params![definition_id],
    )?;
    Ok(())
}

fn validate_alert_references_tx(tx: &Transaction<'_>, d: &Definition) -> Result<(), StoreError> {
    validate_alert_references_conn(tx, d)
}

fn validate_alert_references_conn(conn: &Connection, d: &Definition) -> Result<(), StoreError> {
    let Some(alerts) = &d.alerts else {
        return Ok(());
    };
    let mut seen = HashSet::with_capacity(alerts.len());
    for name in alerts {
        if !seen.insert(name.as_str()) {
            return Err(StoreError::UnknownAlertChannel(format!(
                "{}.alerts",
                d.name
            )));
        }
        let exists = conn
            .query_row(
                "SELECT 1 FROM alert_channels WHERE name=?",
                params![name],
                |r| r.get::<_, i64>(0),
            )
            .optional()?;
        if exists.is_none() {
            return Err(StoreError::UnknownAlertChannel(format!(
                "{}.alerts: {:?}",
                d.name, name
            )));
        }
    }
    Ok(())
}

fn get_or_insert_job(
    job_stats: &mut HashMap<String, i32>,
    jobs: &mut Vec<RunJobMetrics>,
    job_duration_counts: &mut Vec<usize>,
    name: &str,
) -> i32 {
    if let Some(&idx) = job_stats.get(name) {
        return idx;
    }
    let idx = jobs.len() as i32;
    job_stats.insert(name.to_string(), idx);
    jobs.push(RunJobMetrics {
        name: name.to_string(),
        ..RunJobMetrics::default()
    });
    job_duration_counts.push(0);
    idx
}

fn partition_point_usize(n: usize, pred: impl Fn(usize) -> bool) -> usize {
    let mut lo = 0usize;
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn percentile_ranks(count: usize) -> Option<(usize, usize)> {
    if count == 0 {
        return None;
    }
    let p50 = (count - 1).min((count as f64 * 0.5) as usize);
    let p95 = (count - 1).min((count as f64 * 0.95) as usize);
    Some((p50, p95))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{KIND_JOB, KIND_WORKER};
    use chrono::TimeZone;
    use tempfile::TempDir;

    fn open_test_store(dir: &Path) -> Arc<Store> {
        Store::open_with_history_env(dir, sqlite::Options::default(), None).expect("open store")
    }

    fn job_def(name: &str) -> Definition {
        Definition {
            name: name.to_string(),
            kind: KIND_JOB.to_string(),
            command: "true".to_string(),
            shell: "/bin/sh".to_string(),
            timezone: "UTC".to_string(),
            on_overlap: "skip".to_string(),
            catch_up: "none".to_string(),
            success_codes: Some(vec![0]),
            ..Definition::default()
        }
    }

    fn make_run(d: &Definition, id: &str, status: &str, queued_at: DateTime<Utc>) -> Run {
        Run {
            id: id.to_string(),
            definition_id: d.id,
            job: d.name.clone(),
            kind: d.kind.clone(),
            revision: d.revision,
            definition_hash: "hash".to_string(),
            status: status.to_string(),
            trigger: "manual".to_string(),
            attempt: 1,
            queued_at,
            log_ref: format!("file:{id}"),
            ..Run::default()
        }
    }

    fn test_limits() -> QueueLimits {
        QueueLimits {
            max_items: 5,
            max_per_job: 3,
            max_bytes: 1 << 20,
            max_age: Duration::from_secs(60),
        }
    }

    fn writer_synchronous(s: &Store) -> i64 {
        s.backend
            .with_writer(|conn| {
                let v: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
                Ok(v)
            })
            .expect("query PRAGMA synchronous")
    }

    #[test]
    fn store_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Store>();
        assert_send_sync::<Arc<Store>>();
    }

    #[test]
    fn fresh_schema_identity_meta_and_reopen() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        assert!(!s.read_only());
        assert_eq!(s.schema_version().unwrap(), SCHEMA_VERSION);
        s.ping().unwrap();

        let (app, ver) = s
            .backend
            .with_writer(|c| Ok(sqlite::schema_id(c)?))
            .unwrap();
        assert_eq!(app, APPLICATION_ID);
        assert_eq!(ver, SCHEMA_VERSION);

        assert!(matches!(s.meta("missing"), Err(StoreError::NotFound)));
        s.set_meta("instance", "one").unwrap();
        s.close().unwrap();

        let s2 = open_test_store(dir.path());
        assert_eq!(s2.meta("instance").unwrap(), "one");
        let (w_stats, r_stats) = s2.pool_stats();
        assert_eq!(w_stats.open, 1);
        assert!(r_stats.open >= 1);
        s2.close().unwrap();
    }

    #[test]
    fn pre_release_and_newer_schema_refused_without_ro_fallback() {
        for ver in [1, 12] {
            let dir = TempDir::new().unwrap();
            let conn = Connection::open(dir.path().join("minicrond.db")).unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL); PRAGMA user_version={ver};"
            ))
            .unwrap();
            drop(conn);
            let err = Store::open_with_history_env(dir.path(), sqlite::Options::default(), None)
                .err()
                .expect("expected pre-0.6 refusal");
            assert!(matches!(err, StoreError::UnsupportedSchema(ref m) if m.contains("pre-0.6")));
            assert!(!err.is_storage_unavailable());
        }

        let dir = TempDir::new().unwrap();
        let conn = Connection::open(dir.path().join("minicrond.db")).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA application_id={}; PRAGMA user_version=99;",
            APPLICATION_ID as i32
        ))
        .unwrap();
        drop(conn);
        let err = Store::open_with_history_env(dir.path(), sqlite::Options::default(), None)
            .err()
            .expect("expected newer schema refusal");
        assert!(matches!(err, StoreError::UnsupportedSchema(ref m) if m.contains("newer")));
    }

    #[cfg(unix)]
    #[test]
    fn open_read_only_data_directory_fallback_and_missing_db_fails() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return; // root ignores directory permissions
        }

        // Existing DB in 0o500 directory falls back to immutable read-only.
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        s.put_definition(job_def("kept"), 0, "test").unwrap();
        s.close().unwrap();

        for name in ["minicrond.db-wal", "minicrond.db-shm"] {
            assert!(
                !dir.path().join(name).exists(),
                "{name} left behind after close"
            );
        }

        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        let ro = Store::open_with_history_env(dir.path(), sqlite::Options::default(), None);
        let ro = match ro {
            Ok(s) => s,
            Err(e) => {
                let _ =
                    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700));
                panic!("read-only open failed: {e}");
            }
        };
        assert!(ro.read_only());
        assert!(!ro.history_sync_stats().deferred);
        let defs = ro.definitions().unwrap();
        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].name, "kept");
        let write_err = ro.put_definition(job_def("new"), 0, "test").unwrap_err();
        assert!(write_err.is_storage_unavailable());
        ro.close().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        // Empty 0o500 directory stays fatal.
        let empty = TempDir::new().unwrap();
        std::fs::set_permissions(empty.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        let err = Store::open_with_history_env(empty.path(), sqlite::Options::default(), None)
            .err()
            .expect("empty RO dir must fail");
        assert!(err.is_storage_unavailable());
        std::fs::set_permissions(empty.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn definitions_crud_revisions_config_ownership_and_preconditions() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());

        let d1 = s.create_definition(job_def("alpha"), "api").unwrap();
        assert_eq!(d1.revision, 1);
        assert!(d1.id > 0);
        // create_definition rejects existing name
        assert!(matches!(
            s.create_definition(job_def("alpha"), "api"),
            Err(StoreError::RevisionConflict)
        ));
        // Wrong expected revision rejected
        assert!(matches!(
            s.put_definition(job_def("alpha"), 99, "api"),
            Err(StoreError::RevisionConflict)
        ));
        let mut updated = job_def("alpha");
        updated.command = "echo hi".into();
        let d2 = s.put_definition(updated, 1, "api").unwrap();
        assert_eq!(d2.id, d1.id);
        assert_eq!(d2.revision, 2);

        // Read pool sees committed writes immediately
        let (rd, hash) = s.read_definition("alpha").unwrap();
        assert_eq!(rd.revision, 2);
        assert_eq!(rd.command, "echo hi");
        assert!(!hash.is_empty());

        // SetEnabled bumps revision
        s.set_enabled("alpha", false).unwrap();
        let (rd, _) = s.definition("alpha").unwrap();
        assert_eq!(rd.revision, 3);
        assert!(!rd.is_enabled());

        // Delete soft-deletes; create_definition still rejects reused deleted name;
        // put_definition with expected != 0 rejects deleted name; expected == 0 resurrects.
        s.delete_definition("alpha", "api").unwrap();
        assert!(matches!(s.definition("alpha"), Err(StoreError::NotFound)));
        assert!(matches!(
            s.create_definition(job_def("alpha"), "api"),
            Err(StoreError::RevisionConflict)
        ));
        assert!(matches!(
            s.put_definition(job_def("alpha"), 3, "api"),
            Err(StoreError::RevisionConflict)
        ));
        let d4 = s.put_definition(job_def("alpha"), 0, "api").unwrap();
        assert_eq!(d4.id, d1.id);
        assert_eq!(d4.revision, 4);

        // Config-owned definitions
        let mut cfg = job_def("internal");
        cfg.schedule = "@every 1m".into();
        s.sync_config_definitions(&[cfg.clone()]).unwrap();
        let (first, _) = s.definition("internal").unwrap();
        assert_eq!(first.source, SOURCE_CONFIG);
        assert_eq!(first.revision, 1);

        // Idempotent sync does not bump revision
        s.sync_config_definitions(&[cfg.clone()]).unwrap();
        let (second, _) = s.definition("internal").unwrap();
        assert_eq!(second.revision, 1);

        // API edits refused as ReadOnly
        assert!(matches!(
            s.put_definition(cfg.clone(), 1, "api"),
            Err(StoreError::ReadOnly)
        ));
        assert!(matches!(
            s.set_enabled("internal", false),
            Err(StoreError::ReadOnly)
        ));
        assert!(matches!(
            s.delete_definition("internal", "api"),
            Err(StoreError::ReadOnly)
        ));
        assert!(matches!(
            s.import_definitions(&[cfg.clone()], "api"),
            Err(StoreError::ReadOnly)
        ));

        // Config collision with registry definition is atomic
        assert!(s
            .sync_config_definitions(&[job_def("brand-new"), job_def("alpha")])
            .is_err());
        assert!(matches!(s.definition("brand-new"), Err(StoreError::NotFound)));

        // Config update bumps revision; empty sync removes; re-sync restores same id
        cfg.command = "echo changed".into();
        s.sync_config_definitions(&[cfg.clone()]).unwrap();
        let (changed, _) = s.definition("internal").unwrap();
        assert_eq!(changed.id, first.id);
        assert_eq!(changed.revision, 2);

        s.sync_config_definitions(&[]).unwrap();
        assert!(matches!(s.definition("internal"), Err(StoreError::NotFound)));
        assert_eq!(s.retention_definitions().unwrap().len(), 2);

        s.sync_config_definitions(&[cfg]).unwrap();
        let (restored, _) = s.definition("internal").unwrap();
        assert_eq!(restored.id, first.id);
    }

    #[test]
    fn run_transitions_accounting_idempotent_finish_and_recovery() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("runner"), 0, "test").unwrap();

        let now = Utc::now();
        let mut r = make_run(&d, "r1", "pending", now);
        r.trigger = "schedule".into();
        r.scheduled_for = Some(now);
        s.create_run(&r).unwrap();

        // Duplicate scheduled occurrence hits SQLITE_CONSTRAINT (not storage unavailable)
        let dup = make_run(&d, "r1-dup", "pending", now);
        let dup = Run {
            trigger: "schedule".into(),
            scheduled_for: Some(now),
            ..dup
        };
        let err = s.create_run(&dup).unwrap_err();
        assert!(err.is_constraint_error());
        assert!(!err.is_storage_unavailable());

        s.start_run("r1", 1234, 1234, "boot:1", now).unwrap();
        // Second start fails with InvalidTransition
        assert!(matches!(
            s.start_run("r1", 1234, 1234, "boot:1", now),
            Err(StoreError::InvalidTransition)
        ));

        let usage = ResourceUsage {
            user_cpu_us: 12345,
            system_cpu_us: 678,
            peak_rss_bytes: 4 << 20,
        };
        // Idempotent finish retry succeeds twice with identical status
        for _ in 0..2 {
            s.finish_run_with_usage(
                "r1",
                "succeeded",
                "exit",
                Some(0),
                "",
                now,
                512,
                false,
                Some(usage),
            )
            .unwrap();
        }
        // Different terminal status is rejected
        assert!(matches!(
            s.finish_run("r1", "failed", "exit", Some(1), "", now, 512, false),
            Err(StoreError::InvalidTransition)
        ));

        let got = s.scheduled_run(d.id, now).unwrap();
        assert_eq!(got.id, "r1");
        assert_eq!(got.exit_code, Some(0));
        assert_eq!(got.resource_usage, Some(usage));

        // Recoverable + Recover
        let r_active = make_run(&d, "r-active", "running", now);
        s.create_run(&r_active).unwrap();
        let rec = s.recoverable().unwrap();
        assert_eq!(rec.len(), 1);
        assert_eq!(rec[0].id, "r-active");
        s.recover().unwrap();
        let r_after = s.read_run("r-active").unwrap();
        assert_eq!(r_after.status, "interrupted");
        assert_eq!(r_after.end_reason, "crash_recovery");
    }

    #[test]
    fn idempotency_24h_and_admit_atomic() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("idem"), 0, "test").unwrap();

        let r1 = make_run(&d, "run-1", "pending", Utc::now());
        assert_eq!(
            s.admit_idempotent_run(&r1, "admin", "trigger", "k1", "h1")
                .unwrap(),
            None
        );
        // Replay returns existing run id
        let r2 = make_run(&d, "run-2", "pending", Utc::now());
        assert_eq!(
            s.admit_idempotent_run(&r2, "admin", "trigger", "k1", "h1")
                .unwrap(),
            Some("run-1".to_string())
        );
        assert!(matches!(s.run("run-2"), Err(StoreError::NotFound)));

        // Conflicting hash returns IdempotencyConflict
        assert!(matches!(
            s.admit_idempotent_run(&r2, "admin", "trigger", "k1", "h2"),
            Err(StoreError::IdempotencyConflict)
        ));
        assert!(matches!(
            s.idempotent_run("admin", "trigger", "k1", "h2"),
            Err(StoreError::IdempotencyConflict)
        ));
        assert_eq!(
            s.idempotent_run("admin", "trigger", "k1", "h1").unwrap(),
            "run-1"
        );
        assert!(matches!(
            s.save_idempotency("admin", "trigger", "k1", "h1", "run-1"),
            Err(StoreError::IdempotencyKeyExists)
        ));

        // Expired key (>24h) can be replaced
        let old = (Utc::now() - chrono::Duration::hours(25)).timestamp_micros();
        s.backend
            .with_writer(|c| {
                c.execute(
                    "UPDATE idempotency SET created_us=? WHERE key='k1'",
                    params![old],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            s.idempotent_run("admin", "trigger", "k1", "h1"),
            Err(StoreError::NotFound)
        ));
        assert_eq!(
            s.admit_idempotent_run(&r2, "admin", "trigger", "k1", "h2")
                .unwrap(),
            None
        );
        assert_eq!(
            s.idempotent_run("admin", "trigger", "k1", "h2").unwrap(),
            "run-2"
        );
    }

    #[test]
    fn queue_limits_heads_dequeue_expire_cancel_and_definition_drop() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let da = s.put_definition(job_def("a"), 0, "test").unwrap();
        let db = s.put_definition(job_def("b"), 0, "test").unwrap();
        let lim = test_limits();

        for i in 0..3 {
            assert_eq!(
                s.enqueue_run(&make_run(&da, &format!("a{i}"), "pending", Utc::now()), None, &lim, false)
                    .unwrap(),
                None
            );
        }
        // Per-job limit
        assert!(matches!(
            s.enqueue_run(&make_run(&da, "a3", "pending", Utc::now()), None, &lim, false),
            Err(StoreError::QueueFull)
        ));
        // Unique check
        assert!(matches!(
            s.enqueue_run(&make_run(&da, "a4", "pending", Utc::now()), None, &lim, true),
            Err(StoreError::QueueDuplicate)
        ));
        // Total limit
        for i in 0..2 {
            s.enqueue_run(&make_run(&db, &format!("b{i}"), "pending", Utc::now()), None, &lim, false)
                .unwrap();
        }
        assert!(matches!(
            s.enqueue_run(&make_run(&db, "b2", "pending", Utc::now()), None, &lim, false),
            Err(StoreError::QueueFull)
        ));
        assert!(matches!(s.run("b2"), Err(StoreError::NotFound)));

        let stats = s.queue_stats().unwrap();
        assert_eq!(stats.depth, 5);
        assert!(stats.bytes > 0);
        assert!(stats.oldest_us > 0);
        assert_eq!(s.queue_stats_read().unwrap(), stats);

        // Heads returns oldest per definition in seq order
        let heads = s.queue_heads(10).unwrap();
        assert_eq!(heads.len(), 2);
        assert_eq!(heads[0].run_id, "a0");
        assert_eq!(heads[1].run_id, "b0");

        // Dequeue single-shot
        s.dequeue_run("a0", 7, "newhash", "boot-1").unwrap();
        let r = s.run("a0").unwrap();
        assert_eq!(r.status, "pending");
        assert_eq!(r.revision, 7);
        assert_eq!(r.definition_hash, "newhash");
        assert!(matches!(
            s.dequeue_run("a0", 7, "newhash", "boot-1"),
            Err(StoreError::InvalidTransition)
        ));

        // CancelQueued
        s.cancel_queued("a1", Utc::now()).unwrap();
        let r = s.run("a1").unwrap();
        assert_eq!(r.status, "stopped");
        assert_eq!(r.end_reason, "queue_cancelled");
        assert!(matches!(
            s.cancel_queued("a1", Utc::now()),
            Err(StoreError::InvalidTransition)
        ));

        // ExpireQueued
        let expired = s
            .expire_queued(Utc::now() + chrono::Duration::seconds(120), 1)
            .unwrap();
        assert_eq!(expired, vec!["a2".to_string()]);
        let r = s.run("a2").unwrap();
        assert_eq!(r.status, "skipped");
        assert_eq!(r.end_reason, "queue_expired");

        // Disabling definition drops its remaining queued items
        s.set_enabled("b", false).unwrap();
        for id in ["b0", "b1"] {
            let r = s.run(id).unwrap();
            assert_eq!(r.status, "skipped");
            assert_eq!(r.end_reason, "definition_disabled");
        }
        assert_eq!(s.queue_stats().unwrap().depth, 0);
        assert!(s.next_queue_expiry().unwrap().is_none());

        // Byte limit enforcement
        let r_sample = make_run(&da, "c0", "pending", Utc::now());
        let tight = QueueLimits {
            max_items: 100,
            max_per_job: 100,
            max_bytes: 2 * queue_payload_bytes(&r_sample, None),
            max_age: Duration::from_secs(60),
        };
        s.enqueue_run(&make_run(&da, "c0", "pending", Utc::now()), None, &tight, false)
            .unwrap();
        s.enqueue_run(&make_run(&da, "c1", "pending", Utc::now()), None, &tight, false)
            .unwrap();
        assert!(matches!(
            s.enqueue_run(&make_run(&da, "c2", "pending", Utc::now()), None, &tight, false),
            Err(StoreError::QueueFull)
        ));
    }

    #[test]
    fn alert_channels_atomic_delete_and_delivery_observations() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());

        let mut ch = AlertChannel {
            name: "ops".into(),
            channel_type: "telegram".into(),
            bot_token: "123:private_token".into(),
            chat_id: "-123".into(),
            ..AlertChannel::default()
        };
        s.put_alert_channel(ch.clone(), "test").unwrap();
        // Edit with blank token preserves existing token
        ch.bot_token.clear();
        ch.chat_id = "-456".into();
        s.put_alert_channel(ch, "test").unwrap();

        let got = s.alert_channel("ops").unwrap();
        assert_eq!(got.bot_token, "123:private_token");
        assert_eq!(got.chat_id, "-456");
        assert_eq!(got.batch_window, 10);

        // Audit must not leak bot_token
        let audit: String = s
            .backend
            .with_writer(|c| {
                Ok(c.query_row("SELECT group_concat(after) FROM audit", [], |r| r.get(0))?)
            })
            .unwrap();
        assert!(!audit.contains("private_token"));
        assert!(!audit.contains("\"bot_token\""));

        // Definition validates alert references in transaction
        let mut bad_def = job_def("bad");
        bad_def.alerts = Some(vec!["missing".into()]);
        assert!(matches!(
            s.put_definition(bad_def, 0, "test"),
            Err(StoreError::UnknownAlertChannel(_))
        ));

        let mut good_def = job_def("good");
        good_def.alerts = Some(vec!["ops".into()]);
        let d = s.put_definition(good_def, 0, "test").unwrap();

        // Refused when referenced & remove_references = false
        assert!(matches!(
            s.delete_alert_channel("ops", false, "test"),
            Err(StoreError::AlertChannelReferenced)
        ));

        // Refused & rolled back when a config-owned definition references it
        let mut cfg = job_def("z-cfg");
        cfg.alerts = Some(vec!["ops".into()]);
        s.sync_config_definitions(&[cfg]).unwrap();
        assert!(matches!(
            s.delete_alert_channel("ops", true, "test"),
            Err(StoreError::ReadOnly)
        ));
        // Registry definition was NOT modified on rollback
        let (still, _) = s.definition("good").unwrap();
        assert_eq!(still.revision, d.revision);
        assert_eq!(still.alerts, Some(vec!["ops".into()]));

        // Remove config ref, then atomic delete removes registry ref and bumps revision
        s.sync_config_definitions(&[]).unwrap();
        s.delete_alert_channel("ops", true, "test").unwrap();
        let (after, _) = s.definition("good").unwrap();
        assert_eq!(after.revision, d.revision + 1);
        assert!(after.alerts.as_ref().is_none_or(Vec::is_empty));
        assert!(matches!(
            s.delete_alert_channel("ops", true, "test"),
            Err(StoreError::NotFound)
        ));

        // Alert delivery observations & deferred missing runs
        let now = Utc::now();
        s.create_run(&make_run(&d, "ar1", "pending", now)).unwrap();
        let missing = s
            .record_alerts_for_stored_runs(&[
                AlertUpdate {
                    run_id: "ar1".into(),
                    channel: "ops".into(),
                    status: "sent".into(),
                    attempts: 1,
                    last_error: String::new(),
                    at: Some(now),
                },
                AlertUpdate {
                    run_id: "not-yet".into(),
                    channel: "ops".into(),
                    status: "queued".into(),
                    attempts: 0,
                    last_error: String::new(),
                    at: Some(now),
                },
            ])
            .unwrap();
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].run_id, "not-yet");

        // Older observation does not overwrite newer one
        s.record_alerts(&[AlertUpdate {
            run_id: "ar1".into(),
            channel: "ops".into(),
            status: "queued".into(),
            attempts: 0,
            last_error: String::new(),
            at: Some(now - chrono::Duration::seconds(5)),
        }])
        .unwrap();
        let alerts = s.run_alerts("ar1").unwrap();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].status, "sent");
        assert_eq!(s.alert_metrics().unwrap().get("sent"), Some(&1));

        s.record_alert("ar1", "ops2", "sending", 1, "").unwrap();
        s.interrupt_alerts().unwrap();
        let alerts = s.run_alerts("ar1").unwrap();
        assert_eq!(alerts[1].status, "interrupted");
    }

    #[test]
    fn worker_exhaustion_revision_guard_and_clear() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let mut w = job_def("w1");
        w.kind = KIND_WORKER.into();
        let d = s.put_definition(w, 0, "test").unwrap();

        let outcome = WorkerExhaustion {
            reason: "start_error".into(),
            last_run_id: "r1".into(),
            attempts: 5,
            revision: d.revision,
            at: Utc::now(),
        };
        s.save_worker_exhaustion(&d, &outcome).unwrap();
        let saved = s.worker_exhaustions().unwrap();
        assert_eq!(saved.get("w1").unwrap().attempts, 5);

        // Editing definition invalidates old revision
        let mut edited = d.clone();
        edited.command = "echo ok".into();
        s.put_definition(edited, d.revision, "test").unwrap();
        assert!(matches!(
            s.save_worker_exhaustion(&d, &outcome),
            Err(StoreError::RevisionConflict)
        ));
        assert!(s.worker_exhaustions().unwrap().is_empty());

        s.clear_worker_exhaustion("").unwrap();
    }

    #[test]
    fn retention_keeps_newest_and_protects_live_idempotency() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("ret"), 0, "test").unwrap();
        let base = Utc::now() - chrono::Duration::hours(48);

        for i in 0..7 {
            let mut at = base + chrono::Duration::hours(i);
            if i == 3 {
                at = base + chrono::Duration::hours(4); // equal sort key tie-break
            }
            let mut r = make_run(&d, &format!("run-{i}"), "succeeded", at);
            r.ended_at = Some(at);
            s.create_run(&r).unwrap();
        }
        s.save_idempotency("client", "trigger", "protected", "hash", "run-2")
            .unwrap();
        // Expired key must not protect run-1
        s.backend
            .with_writer(|c| {
                c.execute(
                    "INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES('client','trigger','expired','hash','run-1',?)",
                    params![(Utc::now() - chrono::Duration::hours(25)).timestamp_micros()],
                )?;
                Ok(())
            })
            .unwrap();

        let mut got = Vec::new();
        let mut cursor: Option<RetentionCandidate> = None;
        loop {
            let page = s
                .retention_candidates(d.id, 2, None, cursor.as_ref(), 2)
                .unwrap();
            if page.is_empty() {
                break;
            }
            let ids: Vec<String> = page.iter().map(|c| c.id.clone()).collect();
            got.extend(ids.clone());
            s.delete_runs(&ids).unwrap();
            cursor = page.last().cloned();
        }
        assert_eq!(got, vec!["run-4", "run-3", "run-1", "run-0"]);

        // Age cap removes run-5, keeps newest (run-6) and protected (run-2)
        let page = s
            .retention_candidates(
                d.id,
                2,
                Some(Utc::now() - chrono::Duration::hours(1)),
                None,
                10,
            )
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id, "run-5");

        // PruneMetadata bounds audit rows
        for i in 0..25 {
            s.backend
                .with_writer(|c| {
                    c.execute(
                        "INSERT INTO audit(at_us,actor,action,target) VALUES(?,?,?,?)",
                        params![i as i64, "test", "put", "job"],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        s.prune_metadata(10).unwrap();
        let audit_count: i64 = s
            .backend
            .with_writer(|c| Ok(c.query_row("SELECT COUNT(*) FROM audit", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(audit_count, 10);
    }

    #[test]
    fn run_metrics_buckets_and_exact_p50_p95() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let da = s.put_definition(job_def("a"), 0, "test").unwrap();
        let db = s.put_definition(job_def("b"), 0, "test").unwrap();

        let base = Utc.with_ymd_and_hms(2026, 9, 26, 12, 0, 0).unwrap();
        let rows = [
            ("a", da.id, 10, 20, 21),
            ("a", da.id, 40, 70, 73),
            ("a", da.id, 70, 80, 85),
            ("b", db.id, 80, 90, 97),
            ("b", db.id, 90, 95, 104),
            ("b", db.id, -10, 25, 36), // bucket-only duration
        ];
        s.backend
            .with_writer(|c| {
                for (i, (job, def_id, q, st, en)) in rows.iter().enumerate() {
                    c.execute(
                        "INSERT INTO runs(run_id,definition_id,job,kind,revision,definition_hash,status,trigger,queued_us,started_us,ended_us) VALUES(?,?,?,'job',1,'hash','succeeded','manual',?,?,?)",
                        params![
                            format!("p-{i}"),
                            def_id,
                            job,
                            (base + chrono::Duration::minutes(*q)).timestamp_micros(),
                            (base + chrono::Duration::minutes(*st)).timestamp_micros(),
                            (base + chrono::Duration::minutes(*en)).timestamp_micros(),
                        ],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        let m = s
            .run_metrics(base, base + chrono::Duration::hours(2), 2)
            .unwrap();
        assert_eq!(m.total, 5);
        assert_eq!(m.succeeded, 5);
        assert_eq!(m.duration_p50_ms, Some(5 * 60 * 1000));
        assert_eq!(m.duration_p95_ms, Some(9 * 60 * 1000));
        assert_eq!(m.jobs.len(), 2);
        assert_eq!(m.jobs[0].name, "a");
        assert_eq!(m.jobs[0].duration_p50_ms, Some(3 * 60 * 1000));
        assert_eq!(m.jobs[0].duration_p95_ms, Some(5 * 60 * 1000));
        assert_eq!(m.jobs[1].name, "b");
        assert_eq!(m.jobs[1].duration_p50_ms, Some(9 * 60 * 1000));
        assert_eq!(m.jobs[1].duration_p95_ms, Some(9 * 60 * 1000));
        assert_eq!(m.buckets[0].duration_p50_ms, Some(11 * 60 * 1000));
        assert_eq!(m.buckets[0].duration_p95_ms, Some(11 * 60 * 1000));
        assert_eq!(m.buckets[1].duration_p50_ms, Some(7 * 60 * 1000));
        assert_eq!(m.buckets[1].duration_p95_ms, Some(9 * 60 * 1000));
    }

    #[test]
    fn schedule_state_and_last_scheduled_fire_uses_index() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("sched"), 0, "test").unwrap();

        let anchor = Utc.with_ymd_and_hms(2026, 1, 1, 10, 0, 0).unwrap();
        let next = anchor + chrono::Duration::minutes(1);
        s.set_schedule_state(d.id, "h1", anchor, Some(anchor), Some(next))
            .unwrap();
        assert_eq!(writer_synchronous(&s), 2);
        assert_eq!(
            s.schedule_next(d.id).unwrap().map(|t| t.timestamp_micros()),
            Some(next.timestamp_micros())
        );
        assert_eq!(s.schedule_next_batch().unwrap().get(&d.id), Some(&next));
        let st = s.schedule_state(d.id).unwrap();
        assert_eq!(st.schedule_hash, "h1");
        assert_eq!(st.last_fire, Some(anchor));
        assert_eq!(st.next_fire, Some(next));

        s.set_schedule_state(d.id, "h2", anchor, None, None).unwrap();
        assert_eq!(s.schedule_next(d.id).unwrap(), None);

        assert_eq!(s.last_scheduled_fire(d.id).unwrap(), None);
        let mut r = make_run(&d, "s1", "skipped", Utc::now());
        r.trigger = "schedule".into();
        r.scheduled_for = Some(next);
        s.create_run(&r).unwrap();
        assert_eq!(s.last_scheduled_fire(d.id).unwrap(), Some(next));

        let plan: String = s
            .backend
            .with_writer(|c| {
                Ok(c.query_row(
                    "EXPLAIN QUERY PLAN SELECT MAX(scheduled_for_us) FROM runs WHERE definition_id=? AND trigger='schedule' AND scheduled_for_us IS NOT NULL",
                    params![d.id],
                    |r| r.get(3),
                )?)
            })
            .unwrap();
        assert!(
            plan.contains("idx_runs_schedule_occurrence"),
            "unexpected plan: {plan}"
        );
    }

    #[test]
    fn deferred_history_sync_fires_once_disarms_retries_and_flushes_on_close() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        s.set_history_sync_interval(Duration::from_millis(80));
        let d = s.put_definition(job_def("hist"), 0, "test").unwrap();

        let idle = s.history_sync_stats();
        assert!(idle.deferred && !idle.dirty && !idle.armed && idle.syncs == 0);

        // Synced writes do not arm the timer
        s.create_run_synced(&make_run(&d, "sync-1", "pending", Utc::now()))
            .unwrap();
        s.finish_run_synced(
            "sync-1",
            "succeeded",
            "exit",
            Some(0),
            "",
            Utc::now(),
            0,
            false,
            None,
        )
        .unwrap();
        let after_synced = s.history_sync_stats();
        assert_eq!(after_synced.relaxed_writes, 0);
        assert!(!after_synced.dirty && !after_synced.armed);

        // Relaxed writes arm once and share one sync commit
        for id in ["a", "b"] {
            s.create_run(&make_run(&d, id, "pending", Utc::now()))
                .unwrap();
            s.finish_run(id, "succeeded", "exit", Some(0), "", Utc::now(), 0, false)
                .unwrap();
        }
        let armed = s.history_sync_stats();
        assert!(armed.dirty && armed.armed && armed.relaxed_writes == 4);

        let deadline = Instant::now() + Duration::from_secs(5);
        while s.history_sync_stats().syncs < 1 {
            assert!(Instant::now() < deadline, "sync never fired");
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(200));
        let clean = s.history_sync_stats();
        assert_eq!(clean.syncs, 1);
        assert!(!clean.dirty && !clean.armed && clean.failures == 0);
        assert!(s.meta("history_synced_us").is_ok());
        assert_eq!(writer_synchronous(&s), 2);

        // Failure retries and recovers
        s.backend
            .with_writer(|c| {
                c.execute_batch("ALTER TABLE meta RENAME TO meta_away")?;
                Ok(())
            })
            .unwrap();
        s.create_run(&make_run(&d, "c", "pending", Utc::now()))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while s.history_sync_stats().failures < 2 {
            assert!(Instant::now() < deadline, "sync failures not retried");
            thread::sleep(Duration::from_millis(10));
        }
        s.backend
            .with_writer(|c| {
                c.execute_batch("ALTER TABLE meta_away RENAME TO meta")?;
                Ok(())
            })
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while s.history_sync_stats().syncs < 2 || s.history_sync_stats().dirty {
            assert!(Instant::now() < deadline, "sync did not recover");
            thread::sleep(Duration::from_millis(10));
        }

        // Close flushes dirty history immediately even with long interval
        s.set_history_sync_interval(Duration::from_secs(3600));
        s.create_run(&make_run(&d, "d", "pending", Utc::now()))
            .unwrap();
        assert!(s.history_sync_stats().dirty);
        s.close().unwrap();
        let closed = s.history_sync_stats();
        assert_eq!(closed.syncs, 3);
        assert!(!closed.dirty && !closed.armed);
    }

    #[test]
    fn history_sync_commit_env_and_normal_mode_disable_deferral() {
        let dir1 = TempDir::new().unwrap();
        let s1 = Store::open_with_history_env(
            dir1.path(),
            sqlite::Options::default(),
            Some("commit"),
        )
        .unwrap();
        let d1 = s1.put_definition(job_def("j"), 0, "test").unwrap();
        s1.create_run(&make_run(&d1, "r1", "pending", Utc::now()))
            .unwrap();
        s1.start_run("r1", 1, 1, "x", Utc::now()).unwrap();
        s1.finish_run("r1", "succeeded", "exit", Some(0), "", Utc::now(), 0, false)
            .unwrap();
        let st1 = s1.history_sync_stats();
        assert!(!st1.deferred && !st1.dirty && !st1.armed && st1.relaxed_writes == 0);
        s1.close().unwrap();
        assert_eq!(s1.history_sync_stats().syncs, 0);

        let dir2 = TempDir::new().unwrap();
        let s2 = Store::open_with_history_env(
            dir2.path(),
            sqlite::Options {
                synchronous: "normal".into(),
                ..sqlite::Options::default()
            },
            None,
        )
        .unwrap();
        assert_eq!(writer_synchronous(&s2), 1);
        let d2 = s2.put_definition(job_def("j"), 0, "test").unwrap();
        s2.create_run(&make_run(&d2, "r1", "pending", Utc::now()))
            .unwrap();
        assert!(!s2.history_sync_stats().deferred);
        assert_eq!(writer_synchronous(&s2), 1);
        s2.close().unwrap();
    }

    #[test]
    fn runs_page_stable_order_and_filters() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("pages"), 0, "test").unwrap();
        let base = Utc::now() - chrono::Duration::minutes(1);

        let mut ra = make_run(&d, "run-a", "failed", base);
        ra.trigger = "manual".into();
        let mut rb = make_run(&d, "run-b", "succeeded", base);
        rb.trigger = "schedule".into();
        let mut rc = make_run(&d, "run-c", "running", base + chrono::Duration::seconds(1));
        rc.trigger = "manual".into();
        for r in [&ra, &rb, &rc] {
            s.create_run(r).unwrap();
        }

        let first = s.runs_page("pages", 2, "", "").unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0].id, "run-c");
        assert_eq!(first[1].id, "run-b");

        // Adding a newer run does not shift page 2
        let rnew = make_run(&d, "run-new", "running", base + chrono::Duration::seconds(2));
        s.create_run(&rnew).unwrap();
        let second = s.runs_page("pages", 2, &first[1].id, "").unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].id, "run-a");

        assert_eq!(s.runs_page("pages", 10, "", "failed").unwrap().len(), 1);
        assert_eq!(s.runs_page("pages", 10, "", "scheduled").unwrap().len(), 1);
        assert_eq!(s.runs_page("pages", 10, "", "active").unwrap().len(), 2);
        assert!(matches!(
            s.runs_page("pages", 10, "nonexistent", ""),
            Err(StoreError::NotFound)
        ));
    }

    #[test]
    fn active_index_covers_queued_and_recover_repairs_only_orphans() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("qjob"), 0, "test").unwrap();

        // Verify idx_runs_active is used for metrics and active filter queries
        for sql in [
            "EXPLAIN QUERY PLAN SELECT job,status,queued_us,started_us,ended_us FROM runs WHERE queued_us>=1 OR ended_us>=1 OR status IN ('queued','pending','running')",
            "EXPLAIN QUERY PLAN SELECT run_id FROM runs WHERE status IN ('queued','pending','running') ORDER BY queued_us DESC, run_id DESC LIMIT 10",
        ] {
            let plans: Vec<String> = s
                .backend
                .with_writer(|c| {
                    let mut stmt = c.prepare(sql)?;
                    let rows = stmt.query_map([], |r| r.get::<_, String>(3))?;
                    let mut out = Vec::new();
                    for r in rows {
                        out.push(r?);
                    }
                    Ok(out)
                })
                .unwrap();
            let joined = plans.join(" | ");
            assert!(
                joined.contains("idx_runs_active"),
                "query plan missing idx_runs_active: {joined}"
            );
        }

        // Valid queued run survives recover(); orphan queued run without exec_queue row is repaired
        s.enqueue_run(
            &make_run(&d, "ok-q", "pending", Utc::now()),
            None,
            &test_limits(),
            false,
        )
        .unwrap();
        s.create_run(&make_run(&d, "orphan-q", "queued", Utc::now()))
            .unwrap();
        s.recover().unwrap();
        assert_eq!(s.run("ok-q").unwrap().status, "queued");
        let orphan = s.run("orphan-q").unwrap();
        assert_eq!(orphan.status, "interrupted");
        assert_eq!(orphan.end_reason, "crash_recovery");

        // Queued runs cannot be deleted by retention DeleteRun / DeleteRuns
        s.delete_run("ok-q").unwrap();
        s.delete_runs(&["ok-q"]).unwrap();
        assert_eq!(s.run("ok-q").unwrap().status, "queued");
    }

    #[test]
    fn enqueue_idempotent_replay_and_alert_channel_cap_and_cascade() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        let d = s.put_definition(job_def("qidem"), 0, "test").unwrap();

        let idem = Idempotency {
            principal: "admin".into(),
            operation: "trigger".into(),
            key: "k1".into(),
            request_hash: "h1".into(),
        };
        assert_eq!(
            s.enqueue_run(
                &make_run(&d, "q0", "pending", Utc::now()),
                Some(&idem),
                &test_limits(),
                false,
            )
            .unwrap(),
            None
        );
        // Replay does not consume queue depth
        assert_eq!(
            s.enqueue_run(
                &make_run(&d, "q1", "pending", Utc::now()),
                Some(&idem),
                &test_limits(),
                false,
            )
            .unwrap(),
            Some("q0".to_string())
        );
        assert_eq!(s.queue_stats().unwrap().depth, 1);

        // Rejected enqueue does not reserve idempotency key
        let full = QueueLimits {
            max_items: 1,
            max_per_job: 1,
            max_bytes: 1 << 20,
            max_age: Duration::from_secs(60),
        };
        let fresh = Idempotency {
            principal: "admin".into(),
            operation: "trigger".into(),
            key: "k2".into(),
            request_hash: "h1".into(),
        };
        assert!(matches!(
            s.enqueue_run(
                &make_run(&d, "q2", "pending", Utc::now()),
                Some(&fresh),
                &full,
                false,
            ),
            Err(StoreError::QueueFull)
        ));
        assert!(matches!(
            s.idempotent_run("admin", "trigger", "k2", "h1"),
            Err(StoreError::NotFound)
        ));

        // Alert channel cap (MAX_ALERT_CHANNELS = 100) + edit at cap allowed
        for i in 0..MAX_ALERT_CHANNELS {
            s.put_alert_channel(
                AlertChannel {
                    name: format!("c{i}"),
                    channel_type: "telegram".into(),
                    bot_token: "123:token".into(),
                    chat_id: "123".into(),
                    ..AlertChannel::default()
                },
                "test",
            )
            .unwrap();
        }
        assert!(matches!(
            s.put_alert_channel(
                AlertChannel {
                    name: "overflow".into(),
                    channel_type: "telegram".into(),
                    bot_token: "123:token".into(),
                    chat_id: "123".into(),
                    ..AlertChannel::default()
                },
                "test",
            ),
            Err(StoreError::AlertChannelLimit)
        ));
        // Editing existing channel at cap succeeds with blank token
        s.put_alert_channel(
            AlertChannel {
                name: "c0".into(),
                channel_type: "telegram".into(),
                chat_id: "456".into(),
                ..AlertChannel::default()
            },
            "test",
        )
        .unwrap();

        // Alert FK constraint & ON DELETE CASCADE
        let fk_err = s.record_alert("missing-run", "c0", "sent", 1, "").unwrap_err();
        assert!(fk_err.is_constraint_error());
        assert!(!fk_err.is_storage_unavailable());

        s.create_run(&make_run(&d, "del-me", "succeeded", Utc::now()))
            .unwrap();
        s.record_alert("del-me", "c0", "sent", 1, "").unwrap();
        s.delete_run("del-me").unwrap();
        assert!(s.run_alerts("del-me").unwrap().is_empty());
    }

    #[test]
    fn relaxed_switches_synchronous_to_normal_and_restores_full() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        assert_eq!(writer_synchronous(&s), 2);
        let inside = s
            .relaxed(|conn| {
                let v: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
                Ok(v)
            })
            .unwrap();
        assert_eq!(inside, 1);
        assert_eq!(writer_synchronous(&s), 2);

        // Error inside relaxed still restores FULL
        let err = s
            .relaxed(|conn| -> Result<(), StoreError> {
                conn.execute("INSERT INTO no_such_table VALUES(1)", [])?;
                Ok(())
            })
            .unwrap_err();
        assert!(err.is_storage_unavailable());
        assert_eq!(writer_synchronous(&s), 2);
    }

    #[tokio::test]
    async fn meta_writer_lazy_spawn_idle_exit_respawn_and_async_lifecycle() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        s.set_history_sync_interval(Duration::from_millis(60));
        s.set_meta_idle_timeout(Duration::from_millis(80));

        // Zero background threads at open and after cold sync operations.
        assert!(!s.meta_writer_running());
        let d = s.put_definition(job_def("async-life"), 0, "test").unwrap();
        s.ping().unwrap();
        assert!(!s.meta_writer_running());

        let now = Utc::now();
        let r = Arc::new(make_run(&d, "ar-1", "pending", now));
        s.create_run_async(Arc::clone(&r)).await.unwrap();
        assert!(s.meta_writer_running());

        let st_after_create = s.history_sync_stats();
        assert!(st_after_create.dirty && st_after_create.armed);
        assert_eq!(st_after_create.relaxed_writes, 1);

        // submit_start_run + start_run_async + finish_run_with_usage_async + set_schedule_state_async
        s.start_run_async("ar-1".into(), 4321, 4321, "boot:9".into(), now)
            .await
            .unwrap();
        let usage = ResourceUsage {
            user_cpu_us: 1000,
            system_cpu_us: 250,
            peak_rss_bytes: 2 << 20,
        };
        s.finish_run_with_usage_async(
            "ar-1".into(),
            "succeeded".into(),
            "exit".into(),
            Some(0),
            String::new(),
            now + chrono::Duration::seconds(1),
            128,
            false,
            Some(usage),
        )
        .await
        .unwrap();
        let next = now + chrono::Duration::minutes(5);
        s.set_schedule_state_async(d.id, "sh1".into(), now, Some(now), Some(next))
            .await
            .unwrap();

        // relaxed_writes counts only create_run + finish_run (2), not start_run / set_schedule_state.
        assert_eq!(s.history_sync_stats().relaxed_writes, 2);

        let got = s.read_run("ar-1").unwrap();
        assert_eq!(got.status, "succeeded");
        assert_eq!(got.pid, 4321);
        assert_eq!(got.log_bytes, 128);
        assert_eq!(got.resource_usage, Some(usage));
        assert_eq!(
            s.schedule_next(d.id).unwrap().map(|t| t.timestamp_micros()),
            Some(next.timestamp_micros())
        );

        // Wait for deferred sync and then idle thread exit.
        let deadline = Instant::now() + Duration::from_secs(5);
        while s.meta_writer_running() {
            assert!(Instant::now() < deadline, "meta writer did not exit idle");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let clean = s.history_sync_stats();
        assert_eq!(clean.syncs, 1);
        assert!(!clean.dirty && !clean.armed && clean.failures == 0);
        let (ws, _) = s.pool_stats();
        assert_eq!(ws.open, 1);
        assert_eq!(ws.in_use, 0);
        assert_eq!(writer_synchronous(&s), 2);

        // Respawn after idle exit works cleanly and reaps old thread handle.
        let r2 = Arc::new(make_run(&d, "ar-2", "pending", now));
        s.create_run_async(r2).await.unwrap();
        assert!(s.meta_writer_running());
        assert_eq!(s.read_run("ar-2").unwrap().status, "pending");
        s.close().unwrap();
        assert!(!s.meta_writer_running());
    }

    #[tokio::test]
    async fn meta_writer_opportunistic_batch_and_statement_local_error_isolation() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        s.set_history_sync_interval(Duration::from_secs(3600));
        let d = s.put_definition(job_def("batch"), 0, "test").unwrap();

        let now = Utc::now();
        // Seed one scheduled occurrence first so the duplicate inside the batch
        // deterministically hits SQLITE_CONSTRAINT regardless of poll order.
        let mut r_sched1 = make_run(&d, "b-sched-1", "pending", now);
        r_sched1.trigger = "schedule".into();
        r_sched1.scheduled_for = Some(now);
        s.create_run_async(Arc::new(r_sched1)).await.unwrap();

        // Hold the writer connection briefly from another thread so all queued
        // async commands accumulate in `MetaWriter`'s queue and drain together
        // in one opportunistic `BEGIN IMMEDIATE ... COMMIT` group commit.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let st_hold = Arc::clone(&s);
        let holder = thread::spawn(move || {
            st_hold
                .backend
                .with_writer(|_conn| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .unwrap();
        });
        entered_rx.recv().unwrap();

        let mut r_sched_dup = make_run(&d, "b-sched-dup", "pending", now);
        r_sched_dup.trigger = "schedule".into();
        r_sched_dup.scheduled_for = Some(now);
        let rx_dup = s.backend.submit(MetaCmdKind::CreateRun {
            run: Arc::new(r_sched_dup),
            synced: false,
        });
        let rx_ok1 = s.backend.submit(MetaCmdKind::CreateRun {
            run: Arc::new(make_run(&d, "b-ok-1", "pending", now)),
            synced: false,
        });
        let rx_ok2 = s.backend.submit(MetaCmdKind::CreateRun {
            run: Arc::new(make_run(&d, "b-ok-2", "pending", now)),
            synced: false,
        });
        let rx_start_ok1 = s.submit_start_run("b-ok-1".into(), 11, 11, "b:11".into(), now);
        let rx_bad_start = s.submit_start_run("no-such-run".into(), 1, 1, "b:1".into(), now);
        let rx_sched_state = s.backend.submit(MetaCmdKind::SetScheduleState {
            definition_id: d.id,
            hash: "bh".into(),
            anchor_us: now.timestamp_micros(),
            last_us: Some(now.timestamp_micros()),
            next_us: None,
        });

        // Release borrow so the actor drains all 6 commands in one group commit.
        release_tx.send(()).unwrap();
        holder.join().unwrap();

        let (res_dup, res_ok1, res_ok2, res_start_ok1, res_bad_start, res_ss) = tokio::join!(
            rx_dup,
            rx_ok1,
            rx_ok2,
            rx_start_ok1,
            rx_bad_start,
            rx_sched_state
        );

        let dup_err = res_dup.unwrap().unwrap_err();
        assert!(dup_err.is_constraint_error());
        assert!(!dup_err.is_storage_unavailable());
        res_ok1.unwrap().unwrap();
        res_ok2.unwrap().unwrap();
        res_start_ok1.unwrap().unwrap();
        assert!(matches!(
            res_bad_start.unwrap(),
            Err(StoreError::InvalidTransition)
        ));
        res_ss.unwrap().unwrap();

        assert_eq!(s.read_run("b-sched-1").unwrap().status, "pending");
        assert_eq!(s.read_run("b-ok-1").unwrap().status, "running");
        assert_eq!(s.read_run("b-ok-1").unwrap().pid, 11);
        assert_eq!(s.read_run("b-ok-2").unwrap().status, "pending");
        assert!(matches!(s.read_run("b-sched-dup"), Err(StoreError::NotFound)));

        // Synced async writes do not increment relaxed_writes.
        let before_synced = s.history_sync_stats().relaxed_writes;
        assert_eq!(before_synced, 3);
        s.create_run_synced_async(Arc::new(make_run(&d, "b-sync", "pending", now)))
            .await
            .unwrap();
        s.finish_run_synced_async(
            "b-sync".into(),
            "succeeded".into(),
            "exit".into(),
            Some(0),
            String::new(),
            now,
            0,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(s.history_sync_stats().relaxed_writes, before_synced);
        assert_eq!(s.read_run("b-sync").unwrap().status, "succeeded");

        s.close().unwrap();
        assert_eq!(s.history_sync_stats().syncs, 1);
    }

    #[tokio::test]
    async fn meta_writer_borrow_handoff_restores_full_and_survives_panic() {
        let dir = TempDir::new().unwrap();
        let s = open_test_store(dir.path());
        s.set_history_sync_interval(Duration::from_secs(3600));
        let d = s.put_definition(job_def("borrow"), 0, "test").unwrap();

        // Relaxed async write leaves actor's connection in SyncMode::Normal.
        let now = Utc::now();
        s.create_run_async(Arc::new(make_run(&d, "bw-1", "pending", now)))
            .await
            .unwrap();
        assert!(s.meta_writer_running());

        // Cold with_writer borrow MUST receive PRAGMA synchronous = 2 (FULL).
        assert_eq!(writer_synchronous(&s), 2);

        // Panic inside a borrowed discard-on-bad closure must discard the
        // tainted connection and wake the actor without deadlocking.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: Result<(), StoreError> = s.backend.with_writer_discard_on_bad(|conn, _| {
                conn.execute_batch("PRAGMA synchronous = NORMAL;")?;
                panic!("simulated borrow panic");
            });
        }));
        assert!(panicked.is_err());

        // Actor lazily reopens clean FULL connection and continues serving.
        assert_eq!(writer_synchronous(&s), 2);
        s.create_run_async(Arc::new(make_run(&d, "bw-2", "pending", now)))
            .await
            .unwrap();
        assert_eq!(s.read_run("bw-2").unwrap().status, "pending");

        // Concurrent cold borrowers from multiple threads while async writes run.
        let mut threads = Vec::new();
        for i in 0..4 {
            let st = Arc::clone(&s);
            threads.push(thread::spawn(move || {
                st.set_meta(&format!("k-{i}"), "ok").unwrap();
                assert_eq!(writer_synchronous(&st), 2);
            }));
        }
        for i in 0..4 {
            s.create_run_async(Arc::new(make_run(&d, &format!("bw-c-{i}"), "pending", now)))
                .await
                .unwrap();
        }
        for t in threads {
            t.join().unwrap();
        }
        s.close().unwrap();
    }

    #[tokio::test]
    async fn meta_writer_commit_env_and_readonly_semantics() {
        // MINICROND_HISTORY_SYNC=commit keeps async create/finish synced.
        let dir1 = TempDir::new().unwrap();
        let s1 = Store::open_with_history_env(
            dir1.path(),
            sqlite::Options::default(),
            Some("commit"),
        )
        .unwrap();
        let d1 = s1.put_definition(job_def("cm"), 0, "test").unwrap();
        let now = Utc::now();
        s1.create_run_async(Arc::new(make_run(&d1, "cm-1", "pending", now)))
            .await
            .unwrap();
        s1.start_run_async("cm-1".into(), 10, 10, "b:1".into(), now)
            .await
            .unwrap();
        s1.finish_run_with_usage_async(
            "cm-1".into(),
            "succeeded".into(),
            "exit".into(),
            Some(0),
            String::new(),
            now,
            0,
            false,
            None,
        )
        .await
        .unwrap();
        let st1 = s1.history_sync_stats();
        assert!(!st1.deferred && !st1.dirty && !st1.armed && st1.relaxed_writes == 0);
        s1.close().unwrap();
        assert_eq!(s1.history_sync_stats().syncs, 0);

        // Backend::ReadOnly async methods immediately fail as storage-unavailable
        // without spawning any background thread (ADR-16).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if unsafe { libc::geteuid() } != 0 {
                let dir2 = TempDir::new().unwrap();
                let rw = open_test_store(dir2.path());
                let d2 = rw.put_definition(job_def("ro-async"), 0, "test").unwrap();
                rw.close().unwrap();

                std::fs::set_permissions(dir2.path(), std::fs::Permissions::from_mode(0o500))
                    .unwrap();
                let ro = Store::open_with_history_env(
                    dir2.path(),
                    sqlite::Options::default(),
                    None,
                )
                .unwrap();
                assert!(ro.read_only());

                let r = Arc::new(make_run(&d2, "ro-1", "pending", now));
                for err in [
                    ro.create_run_async(Arc::clone(&r)).await.unwrap_err(),
                    ro.create_run_synced_async(r).await.unwrap_err(),
                    ro.start_run_async("ro-1".into(), 1, 1, "x".into(), now)
                        .await
                        .unwrap_err(),
                    ro.finish_run_with_usage_async(
                        "ro-1".into(),
                        "succeeded".into(),
                        "exit".into(),
                        Some(0),
                        String::new(),
                        now,
                        0,
                        false,
                        None,
                    )
                    .await
                    .unwrap_err(),
                    ro.finish_run_synced_async(
                        "ro-1".into(),
                        "succeeded".into(),
                        "exit".into(),
                        Some(0),
                        String::new(),
                        now,
                        0,
                        false,
                        None,
                    )
                    .await
                    .unwrap_err(),
                    ro.set_schedule_state_async(d2.id, "h".into(), now, None, None)
                        .await
                        .unwrap_err(),
                ] {
                    assert!(err.is_storage_unavailable(), "expected storage unavailable: {err}");
                    assert!(!err.is_constraint_error());
                }
                assert!(!ro.meta_writer_running());
                ro.close().unwrap();
                std::fs::set_permissions(dir2.path(), std::fs::Permissions::from_mode(0o700))
                    .unwrap();
            }
        }
    }

    #[test]
    fn warm_start_sync_recover_and_interrupt_are_zero_write_and_prunable_probe_tracks_runs() {
        let dir = TempDir::new().unwrap();
        let st = Store::open_with_history_env(
            dir.path(),
            sqlite::Options::with_profile("full", Profile::Minimal),
            None,
        )
        .unwrap();
        assert_eq!(st.pool_stats().1.open, 0, "minimal reader must open lazily");

        let cfg_job = job_def("daily-clean");
        st.sync_config_definitions(std::slice::from_ref(&cfg_job))
            .unwrap();
        assert_eq!(st.mutations_seq(), 1);
        assert!(
            !st.has_prunable_rows(1000).unwrap(),
            "fresh DB with synced config job only has no prunable rows"
        );

        // Warm-restart operations with unchanged config and clean state must
        // issue zero mutations.
        let seq_before = st.mutations_seq();
        st.interrupt_alerts().unwrap();
        st.recover().unwrap();
        st.sync_config_definitions(std::slice::from_ref(&cfg_job))
            .unwrap();
        assert_eq!(st.mutations_seq(), seq_before);

        // Registry conflict is still detected on the fast read-only check.
        let mut api_job = job_def("user-job");
        api_job.command = "true".into();
        st.put_definition(api_job.clone(), 0, "api").unwrap();
        let conflict = st.sync_config_definitions(&[cfg_job.clone(), api_job]);
        assert!(matches!(conflict, Err(StoreError::InvalidInput(_))));

        // Adding a run flips has_prunable_rows and bumps mutations_seq.
        let (def, _) = st.definition("daily-clean").unwrap();
        let run = make_run(&def, "run-1", "succeeded", Utc::now());
        st.create_run(&run).unwrap();
        assert!(st.mutations_seq() > seq_before);
        assert!(st.has_prunable_rows(1000).unwrap());

        st.shrink_idle();
        st.close().unwrap();
    }
}
