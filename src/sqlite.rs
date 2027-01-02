//! Shared SQLite writer, reader, and immutable connection pools, schema identity
//! checks, and error helpers.
//!
//! Ported from Go's `internal/sqlite/` (`sqlite.go`, `stmtcache.go`).
//! Note: `rusqlite::Connection` provides a built-in per-connection prepared
//! statement cache (`prepare_cached`), so each opened connection sets a bounded
//! statement cache capacity instead of maintaining a separate `StmtCache` wrapper.

use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};
use percent_encoding::{percent_encode, AsciiSet, CONTROLS};
use rusqlite::{Connection, ErrorCode, OpenFlags, Transaction, TransactionBehavior};
use serde::Serialize;

use crate::profile::Profile;

/// Maximum number of connections in a read-only pool.
/// Readers never block the writer in WAL mode, so API reads cannot delay run transitions.
pub const READER_CONNS: usize = 4;

/// Truncates the WAL back to this size after a checkpoint so one large
/// transaction does not leave a permanently large file.
pub const JOURNAL_SIZE_LIMIT: i64 = 64 << 20;

/// SQLite `application_id` for the metadata database (`"MCRN"`).
pub const METADATA_APP_ID: u32 = 0x4d43524e;

/// SQLite `application_id` for the log archive database (`"MCRL"`).
pub const LOG_APP_ID: u32 = 0x4d43524c;

/// Current schema version for both metadata and log databases.
pub const SCHEMA_VERSION: i32 = 1;

/// Prepared statement cache capacity per SQLite connection under `Profile::Default`.
#[allow(dead_code)]
const STMT_CACHE_CAPACITY: usize = 64;

/// Releases unused SQLite page-cache memory held by `conn` back to the
/// allocator (`PRAGMA shrink_memory`, invoking `sqlite3_db_release_memory`).
pub fn shrink_connection_memory(conn: &Connection) {
    let _ = conn.execute_batch("PRAGMA shrink_memory;");
}

/// Ensures `SQLITE_CONFIG_MEMSTATUS` is disabled at most once before the first
/// SQLite connection is opened in this process.
static MEMSTATUS_INIT: Once = Once::new();

/// Disables SQLite global memory-statistics accounting (and its global
/// allocator mutex) once before opening any pool connection. Ignores the
/// return code in case SQLite was already initialized in a test binary.
fn disable_memstatus_once() {
    MEMSTATUS_INIT.call_once(|| {
        // SAFETY: `SQLITE_CONFIG_MEMSTATUS` takes a single `c_int` boolean
        // flag. If SQLite is already initialized, `sqlite3_config` safely
        // returns `SQLITE_MISUSE` without mutating state.
        let _ = unsafe {
            rusqlite::ffi::sqlite3_config(
                rusqlite::ffi::SQLITE_CONFIG_MEMSTATUS,
                0 as std::ffi::c_int,
            )
        };
    });
}

/// Active `PRAGMA synchronous` state tracked per writer connection so callers
/// (such as the metadata writer actor) only emit `PRAGMA synchronous = ...`
/// when transitioning modes rather than around every relaxed commit (ADR-18 /
/// ADR-23).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Full,
    Normal,
}

impl SyncMode {
    pub(crate) fn from_sync_full(sync_full: bool) -> Self {
        if sync_full {
            SyncMode::Full
        } else {
            SyncMode::Normal
        }
    }
}

/// Characters that must be percent-encoded in a SQLite `file:` URI path.
const SQLITE_URI_PATH_ENCODE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'%')
    .add(b'?')
    .add(b'#');

/// Tuning options for a database's writer connection.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// SQLite synchronous mode: `"full"` (the default) or `"normal"`.
    pub synchronous: String,
    /// Runtime profile controlling cache bounds, WAL checkpoints, and reader pools.
    pub profile: Profile,
}

impl Options {
    /// Constructs options with an explicit synchronous mode and runtime profile.
    pub fn with_profile(synchronous: impl Into<String>, profile: Profile) -> Self {
        Self {
            synchronous: synchronous.into(),
            profile,
        }
    }

    /// Normalized SQLite `PRAGMA synchronous` value (`"NORMAL"` or `"FULL"`).
    pub fn sync_mode(&self) -> &'static str {
        if self.synchronous.eq_ignore_ascii_case("normal") {
            "NORMAL"
        } else {
            "FULL"
        }
    }

    /// Reports whether these options select `synchronous = FULL` (the default).
    pub fn sync_full(&self) -> bool {
        self.sync_mode() == "FULL"
    }
}

/// Connection pool statistics reported by `GET /api/v1/daemon` under
/// `diagnostics.databases`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PoolStats {
    pub open: i64,
    pub in_use: i64,
    pub wait_count: i64,
    pub wait_ms: i64,
}

/// Errors returned by SQLite pool operations and schema validation.
#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
    #[error("unsupported schema: {0}")]
    UnsupportedSchema(String),
    #[error(transparent)]
    Rusqlite(#[from] rusqlite::Error),
    #[error("database closed")]
    Closed,
    #[error("{0}")]
    Other(String),
}

impl SqliteError {
    /// Reports whether this error indicates an unsupported database schema.
    pub fn is_unsupported_schema(&self) -> bool {
        matches!(self, SqliteError::UnsupportedSchema(_))
    }
}

/// Builds a SQLite URI (`file:<encoded_abs_path>` with optional query string)
/// from a filesystem path, resolving relative paths against the current working
/// directory and percent-encoding `%`, `?`, `#`, spaces, and control bytes.
fn build_sqlite_uri(path: &Path, query: Option<&str>) -> Result<String, SqliteError> {
    let abs: PathBuf = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|e| SqliteError::Other(format!("resolve database path: {e}")))?
    };

    #[cfg(unix)]
    let raw_bytes: &[u8] = {
        use std::os::unix::ffi::OsStrExt;
        abs.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let lossy = abs.to_string_lossy().replace('\\', "/");
    #[cfg(not(unix))]
    let raw_bytes: &[u8] = lossy.as_bytes();

    let encoded = percent_encode(raw_bytes, SQLITE_URI_PATH_ENCODE).to_string();

    // If an absolute path starts with `//`, prefix with `file://` so SQLite does
    // not interpret the first path component as a URI authority.
    let prefix = if encoded.starts_with("//") {
        "file://"
    } else {
        "file:"
    };

    match query {
        Some(q) if !q.is_empty() => Ok(format!("{prefix}{encoded}?{q}")),
        _ => Ok(format!("{prefix}{encoded}")),
    }
}

fn open_writer_conn(uri: &str, opt: &Options) -> Result<Connection, SqliteError> {
    disable_memstatus_once();
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(uri, flags)?;
    conn.set_prepared_statement_cache_capacity(opt.profile.sqlite_stmt_cache_capacity());
    // `PRAGMA temp_store = MEMORY` keeps ephemeral/temp B-trees in RAM (faster
    // sorts/CTEs and avoids disk writes on full volumes under ADR-16).
    let mut pragmas = format!(
        "PRAGMA synchronous = {};\n\
         PRAGMA temp_store = MEMORY;\n\
         PRAGMA foreign_keys = ON;\n\
         PRAGMA busy_timeout = 5000;\n\
         PRAGMA journal_size_limit = {};",
        opt.sync_mode(),
        opt.profile.sqlite_journal_size_limit(),
    );
    if let Some(cache_kib) = opt.profile.sqlite_writer_cache_kib() {
        pragmas.push_str(&format!("\nPRAGMA cache_size = -{cache_kib};"));
    }
    if let Some(autockpt) = opt.profile.sqlite_wal_autocheckpoint() {
        pragmas.push_str(&format!("\nPRAGMA wal_autocheckpoint = {autockpt};"));
    }
    conn.execute_batch(&pragmas)?;
    Ok(conn)
}

fn open_reader_conn(
    uri: &str,
    immutable: bool,
    profile: Profile,
) -> Result<Connection, SqliteError> {
    disable_memstatus_once();
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(uri, flags)?;
    conn.set_prepared_statement_cache_capacity(profile.sqlite_stmt_cache_capacity());
    let mut pragmas = if immutable {
        String::from(
            "PRAGMA temp_store = MEMORY;\n\
             PRAGMA foreign_keys = ON;",
        )
    } else {
        String::from(
            "PRAGMA query_only = 1;\n\
             PRAGMA temp_store = MEMORY;\n\
             PRAGMA foreign_keys = ON;\n\
             PRAGMA busy_timeout = 5000;",
        )
    };
    if let Some(cache_kib) = profile.sqlite_reader_cache_kib() {
        pragmas.push_str(&format!("\nPRAGMA cache_size = -{cache_kib};"));
    }
    conn.execute_batch(&pragmas)?;
    Ok(conn)
}

struct WriterState {
    conn: Option<Connection>,
    current_sync: SyncMode,
    closed: bool,
}

/// Single warm read-write SQLite connection behind a mutex, with lazy reopen
/// after a connection is discarded (e.g. when restoring `PRAGMA synchronous` or
/// `PRAGMA busy_timeout` fails).
pub struct WriterPool {
    uri: String,
    options: Options,
    mu: Mutex<WriterState>,
    open: AtomicI64,
    in_use: AtomicI64,
    wait_count: AtomicI64,
    wait_ns: AtomicU64,
}

impl WriterPool {
    /// Opens a single warm writer connection with configured durability and
    /// integrity pragmas applied on initial open and every lazy reopen.
    pub fn open(path: impl AsRef<Path>, opt: Options) -> Result<Self, SqliteError> {
        let uri = build_sqlite_uri(path.as_ref(), None)?;
        let conn = open_writer_conn(&uri, &opt)?;
        let default_sync = SyncMode::from_sync_full(opt.sync_full());
        Ok(Self {
            uri,
            options: opt,
            mu: Mutex::new(WriterState {
                conn: Some(conn),
                current_sync: default_sync,
                closed: false,
            }),
            open: AtomicI64::new(1),
            in_use: AtomicI64::new(0),
            wait_count: AtomicI64::new(0),
            wait_ns: AtomicU64::new(0),
        })
    }

    /// Returns the options used to configure this writer connection.
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// Reports whether this writer is configured with `synchronous = FULL`.
    pub fn sync_full(&self) -> bool {
        self.options.sync_full()
    }

    /// Acquires exclusive access to the writer connection, lazily reopening it
    /// if a previous caller discarded it and restoring `PRAGMA synchronous =
    /// FULL` if the cached connection was left in `NORMAL` while `sync_full` is
    /// configured.
    pub fn lock(&self) -> Result<WriterGuard<'_>, SqliteError> {
        let mut guard = self.lock_state();

        if guard.closed {
            return Err(SqliteError::Closed);
        }

        let default_sync = SyncMode::from_sync_full(self.options.sync_full());
        if guard.conn.is_none() {
            let conn = open_writer_conn(&self.uri, &self.options)?;
            guard.conn = Some(conn);
            guard.current_sync = default_sync;
            self.open.store(1, Ordering::Relaxed);
        } else if self.options.sync_full() && guard.current_sync != SyncMode::Full {
            let conn = guard.conn.as_mut().expect("checked is_some above");
            if let Err(err) = conn.execute_batch("PRAGMA synchronous = FULL;") {
                // Failed to restore FULL; discard the connection so the next
                // caller opens a fresh connection with clean default pragmas.
                guard.conn = None;
                guard.current_sync = default_sync;
                self.open.store(0, Ordering::Relaxed);
                return Err(SqliteError::from(err));
            }
            guard.current_sync = SyncMode::Full;
        }

        self.in_use.store(1, Ordering::Relaxed);
        Ok(WriterGuard {
            pool: self,
            guard,
            discard: false,
        })
    }

    fn lock_state(&self) -> MutexGuard<'_, WriterState> {
        match self.mu.try_lock() {
            Some(g) => g,
            None => {
                let start = Instant::now();
                let g = self.mu.lock();
                let elapsed_ns = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                self.wait_count.fetch_add(1, Ordering::Relaxed);
                self.wait_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
                g
            }
        }
    }

    /// Checks out ownership of the writer connection and its tracked
    /// [`SyncMode`] for a dedicated writer actor (lazily reopening it if
    /// previously discarded). Callers must coordinate exclusive ownership and
    /// return the connection via [`WriterPool::return_conn`].
    pub(crate) fn take_conn(&self) -> Result<(Connection, SyncMode), SqliteError> {
        let mut guard = self.lock_state();
        if guard.closed {
            return Err(SqliteError::Closed);
        }

        let default_sync = SyncMode::from_sync_full(self.options.sync_full());
        let (conn, mode) = match guard.conn.take() {
            Some(conn) => (conn, guard.current_sync),
            None => {
                let conn = open_writer_conn(&self.uri, &self.options)?;
                guard.current_sync = default_sync;
                self.open.store(1, Ordering::Relaxed);
                (conn, default_sync)
            }
        };
        self.in_use.store(1, Ordering::Relaxed);
        Ok((conn, mode))
    }

    /// Returns a connection checked out via [`WriterPool::take_conn`] (or
    /// `None` if it was discarded after a bad pragma/transaction state),
    /// recording its current [`SyncMode`] and updating pool statistics.
    pub(crate) fn return_conn(&self, conn: Option<Connection>, sync_mode: SyncMode) {
        let mut guard = self.mu.lock();
        let default_sync = SyncMode::from_sync_full(self.options.sync_full());
        self.in_use.store(0, Ordering::Relaxed);
        if guard.closed {
            drop(conn);
            guard.current_sync = default_sync;
            self.open.store(0, Ordering::Relaxed);
            return;
        }
        match conn {
            Some(c) => {
                guard.conn = Some(c);
                guard.current_sync = sync_mode;
                self.open.store(1, Ordering::Relaxed);
            }
            None => {
                guard.conn = None;
                guard.current_sync = default_sync;
                self.open.store(0, Ordering::Relaxed);
            }
        }
    }

    /// Updates the reported `in_use` metric while a dedicated writer actor
    /// holds the checked-out connection (busy during SQL execution, idle while
    /// sleeping for the next command or sync timer).
    pub(crate) fn set_in_use(&self, busy: bool) {
        self.in_use.store(i64::from(busy), Ordering::Relaxed);
    }

    /// Records contention observed by callers waiting on the writer actor's
    /// connection handoff.
    pub(crate) fn record_wait(&self, elapsed_ns: u64) {
        self.wait_count.fetch_add(1, Ordering::Relaxed);
        self.wait_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
    }

    /// Runs `f` with exclusive access to the writer connection, automatically
    /// reopening it if a prior operation discarded it.
    pub fn with_conn<T, E>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<SqliteError>,
    {
        let mut guard = self.lock().map_err(E::from)?;
        f(&mut guard)
    }

    /// Runs `f` with exclusive access to the writer connection and a `discard`
    /// flag. If `f` sets `*discard = true` (or panics before returning), the
    /// underlying SQLite connection is closed and discarded so the next caller
    /// opens a fresh connection with clean default pragmas.
    pub fn with_conn_discard_on_bad<T, E, F>(&self, f: F) -> Result<T, E>
    where
        E: From<SqliteError>,
        F: FnOnce(&mut Connection, &mut bool) -> Result<T, E>,
    {
        let mut guard = self.lock().map_err(E::from)?;
        // Default to discarding if `f` unwinds mid-pragma change.
        guard.discard = true;
        let mut discard = false;
        let res = f(&mut guard, &mut discard);
        guard.discard = discard;
        res
    }

    /// Starts a `BEGIN IMMEDIATE` transaction so a read-then-write transaction
    /// takes the write lock up front instead of failing with
    /// `SQLITE_BUSY_SNAPSHOT` when a reader pool is also using the database.
    pub fn begin_immediate<'a>(conn: &'a mut Connection) -> rusqlite::Result<Transaction<'a>> {
        begin_immediate(conn)
    }

    /// Releases unused SQLite page-cache memory on the writer connection when
    /// it is currently idle in the pool (non-blocking if checked out).
    pub fn shrink_memory(&self) {
        let Some(guard) = self.mu.try_lock() else {
            return;
        };
        if let Some(ref conn) = guard.conn {
            shrink_connection_memory(conn);
        }
    }

    /// Returns a lock-free snapshot of connection pool statistics.
    pub fn stats(&self) -> PoolStats {
        PoolStats {
            open: self.open.load(Ordering::Relaxed),
            in_use: self.in_use.load(Ordering::Relaxed),
            wait_count: self.wait_count.load(Ordering::Relaxed),
            wait_ms: (self.wait_ns.load(Ordering::Relaxed) / 1_000_000) as i64,
        }
    }

    /// Closes the writer connection and prevents any future checkouts.
    pub fn close(&self) {
        let mut guard = self.mu.lock();
        guard.closed = true;
        guard.current_sync = SyncMode::from_sync_full(self.options.sync_full());
        if guard.conn.take().is_some() {
            self.open.store(0, Ordering::Relaxed);
        }
    }
}

/// RAII guard for exclusive access to a [`WriterPool`]'s SQLite connection.
pub struct WriterGuard<'a> {
    pool: &'a WriterPool,
    guard: MutexGuard<'a, WriterState>,
    discard: bool,
}

impl WriterGuard<'_> {
    /// Marks this connection to be closed and discarded on drop (matching Go's
    /// `driver.ErrBadConn`), forcing the next checkout to open a replacement
    /// connection with fresh default pragmas.
    pub fn mark_bad(&mut self) {
        self.discard = true;
    }

    /// Marks this connection bad and drops the guard immediately.
    pub fn discard(mut self) {
        self.discard = true;
    }
}

impl Deref for WriterGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.guard
            .conn
            .as_ref()
            .expect("WriterGuard always holds an open connection")
    }
}

impl DerefMut for WriterGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard
            .conn
            .as_mut()
            .expect("WriterGuard always holds an open connection")
    }
}

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        if self.discard && self.guard.conn.take().is_some() {
            self.guard.current_sync = SyncMode::from_sync_full(self.pool.options.sync_full());
            self.pool.open.store(0, Ordering::Relaxed);
        }
        self.pool.in_use.store(0, Ordering::Relaxed);
    }
}

/// Starts a `BEGIN IMMEDIATE` transaction on `conn`.
pub fn begin_immediate<'a>(conn: &'a mut Connection) -> rusqlite::Result<Transaction<'a>> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
}

struct ReaderState {
    idle: Vec<(Connection, Instant)>,
    open: usize,
    in_use: usize,
    opening: usize,
    idle_timeout: Option<Duration>,
    reaper_armed: bool,
    closed: bool,
}

struct ReaderPoolInner {
    uri: String,
    immutable: bool,
    max_conns: usize,
    profile: Profile,
    mu: Mutex<ReaderState>,
    cond: Condvar,
    open: AtomicI64,
    in_use: AtomicI64,
    wait_count: AtomicI64,
    wait_ns: AtomicU64,
}

/// Small bounded pool of read-only SQLite connections.
pub struct ReaderPool {
    inner: Arc<ReaderPoolInner>,
}

impl ReaderPool {
    /// Opens a read-only pool for queries that must not queue behind writes.
    /// The database file must already exist.
    pub fn open_reader(path: impl AsRef<Path>) -> Result<Self, SqliteError> {
        Self::open_reader_with_profile(path, Profile::Default)
    }

    /// Opens a read-only pool configured for `profile` (`Profile::Minimal`
    /// caps connections at 2, opens lazily on first read, shrinks caches on
    /// return, and reaps idle connections after 30 s).
    pub fn open_reader_with_profile(
        path: impl AsRef<Path>,
        profile: Profile,
    ) -> Result<Self, SqliteError> {
        let uri = build_sqlite_uri(path.as_ref(), Some("mode=ro"))?;
        Self::open_internal(uri, false, profile)
    }

    /// Opens a read-only immutable pool (`mode=ro&immutable=1`) for reading a
    /// database on storage this process cannot write (no locking and no `-shm`
    /// file required). Only use while no other process writes the database.
    pub fn open_immutable(path: impl AsRef<Path>) -> Result<Self, SqliteError> {
        Self::open_immutable_with_profile(path, Profile::Default)
    }

    /// Opens a read-only immutable pool configured for `profile`.
    pub fn open_immutable_with_profile(
        path: impl AsRef<Path>,
        profile: Profile,
    ) -> Result<Self, SqliteError> {
        let uri = build_sqlite_uri(path.as_ref(), Some("mode=ro&immutable=1"))?;
        Self::open_internal(uri, true, profile)
    }

    fn open_internal(
        uri: String,
        immutable: bool,
        profile: Profile,
    ) -> Result<Self, SqliteError> {
        let max_conns = profile.sqlite_reader_max_conns();
        let lazy = profile.sqlite_reader_lazy_open() && !immutable;
        let mut idle = Vec::with_capacity(max_conns);
        let initial_open = if lazy {
            0
        } else {
            let initial = open_reader_conn(&uri, immutable, profile)?;
            idle.push((initial, Instant::now()));
            1
        };
        Ok(Self {
            inner: Arc::new(ReaderPoolInner {
                uri,
                immutable,
                max_conns,
                profile,
                mu: Mutex::new(ReaderState {
                    idle,
                    open: initial_open,
                    in_use: 0,
                    opening: 0,
                    idle_timeout: profile.sqlite_reader_idle_timeout(),
                    reaper_armed: false,
                    closed: false,
                }),
                cond: Condvar::new(),
                open: AtomicI64::new(initial_open as i64),
                in_use: AtomicI64::new(0),
                wait_count: AtomicI64::new(0),
                wait_ns: AtomicU64::new(0),
            }),
        })
    }

    /// Checks out a read-only connection from the pool, opening a new one if
    /// below the pool cap or waiting on a condvar until one is returned.
    pub fn get(&self) -> Result<ReaderGuard<'_>, SqliteError> {
        let inner = &self.inner;
        let mut state = inner.mu.lock();
        let mut wait_start: Option<Instant> = None;

        loop {
            if state.closed {
                inner.record_wait(wait_start);
                return Err(SqliteError::Closed);
            }

            if let Some((conn, _)) = state.idle.pop() {
                state.in_use += 1;
                inner.in_use.store(state.in_use as i64, Ordering::Relaxed);
                inner.record_wait(wait_start);
                return Ok(ReaderGuard {
                    pool: self,
                    conn: Some(conn),
                });
            }

            if state.open + state.opening < inner.max_conns {
                state.opening += 1;
                drop(state);
                inner.record_wait(wait_start);
                return self.finish_open();
            }

            if wait_start.is_none() {
                wait_start = Some(Instant::now());
            }
            inner.cond.wait(&mut state);
        }
    }

    /// Runs `f` with a checked-out read-only connection from the pool.
    pub fn with_conn<T, E>(&self, f: impl FnOnce(&Connection) -> Result<T, E>) -> Result<T, E>
    where
        E: From<SqliteError>,
    {
        let guard = self.get().map_err(E::from)?;
        f(&guard)
    }

    /// Closes any idle connections whose idle time has reached the configured
    /// idle timeout. Returns the number of connections closed.
    pub fn reap_idle(&self) -> usize {
        let to_drop = {
            let mut state = self.inner.mu.lock();
            let Some(timeout) = state.idle_timeout else {
                return 0;
            };
            self.inner.drain_expired_locked(&mut state, timeout)
        };
        let n = to_drop.len();
        drop(to_drop);
        n
    }

    /// Immediately closes all idle connections in the pool (leaving checked-out
    /// connections undisturbed). Returns the number of connections closed.
    pub fn close_idle(&self) -> usize {
        let to_drop = {
            let mut state = self.inner.mu.lock();
            let dropped: Vec<Connection> = state.idle.drain(..).map(|(c, _)| c).collect();
            state.open = state.open.saturating_sub(dropped.len());
            self.inner.open.store(state.open as i64, Ordering::Relaxed);
            dropped
        };
        let n = to_drop.len();
        drop(to_drop);
        n
    }

    #[cfg(test)]
    pub(crate) fn set_idle_timeout(&self, timeout: Option<Duration>) {
        self.inner.mu.lock().idle_timeout = timeout;
    }

    /// Returns a lock-free snapshot of connection pool statistics.
    pub fn stats(&self) -> PoolStats {
        PoolStats {
            open: self.inner.open.load(Ordering::Relaxed),
            in_use: self.inner.in_use.load(Ordering::Relaxed),
            wait_count: self.inner.wait_count.load(Ordering::Relaxed),
            wait_ms: (self.inner.wait_ns.load(Ordering::Relaxed) / 1_000_000) as i64,
        }
    }

    /// Closes all idle connections, wakes any waiting callers with
    /// [`SqliteError::Closed`], and ensures checked-out connections close on
    /// drop rather than returning to the idle list.
    pub fn close(&self) {
        let dropped = {
            let mut state = self.inner.mu.lock();
            state.closed = true;
            let dropped: Vec<Connection> = state.idle.drain(..).map(|(c, _)| c).collect();
            state.open = state.open.saturating_sub(dropped.len());
            self.inner.open.store(state.open as i64, Ordering::Relaxed);
            self.inner.cond.notify_all();
            dropped
        };
        drop(dropped);
    }

    fn finish_open(&self) -> Result<ReaderGuard<'_>, SqliteError> {
        struct OpeningSlot<'a>(&'a ReaderPoolInner, bool);
        impl Drop for OpeningSlot<'_> {
            fn drop(&mut self) {
                if !self.1 {
                    let mut state = self.0.mu.lock();
                    state.opening = state.opening.saturating_sub(1);
                    self.0.cond.notify_one();
                }
            }
        }

        let inner = &self.inner;
        let mut slot = OpeningSlot(inner, false);
        let opened = open_reader_conn(&inner.uri, inner.immutable, inner.profile);

        let mut state = inner.mu.lock();
        state.opening = state.opening.saturating_sub(1);
        slot.1 = true;

        match opened {
            Err(err) => {
                inner.cond.notify_one();
                Err(err)
            }
            Ok(conn) => {
                if state.closed {
                    drop(conn);
                    inner.cond.notify_all();
                    return Err(SqliteError::Closed);
                }
                state.open += 1;
                state.in_use += 1;
                inner.open.store(state.open as i64, Ordering::Relaxed);
                inner.in_use.store(state.in_use as i64, Ordering::Relaxed);
                Ok(ReaderGuard {
                    pool: self,
                    conn: Some(conn),
                })
            }
        }
    }
}

impl ReaderPoolInner {
    fn record_wait(&self, start: Option<Instant>) {
        if let Some(start) = start {
            let elapsed_ns = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
            self.wait_count.fetch_add(1, Ordering::Relaxed);
            self.wait_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
        }
    }

    fn drain_expired_locked(
        &self,
        state: &mut ReaderState,
        timeout: Duration,
    ) -> Vec<Connection> {
        let now = Instant::now();
        let mut keep = Vec::with_capacity(state.idle.len());
        let mut expired = Vec::new();
        for (conn, returned_at) in state.idle.drain(..) {
            if now.saturating_duration_since(returned_at) >= timeout {
                expired.push(conn);
            } else {
                keep.push((conn, returned_at));
            }
        }
        state.idle = keep;
        if !expired.is_empty() {
            state.open = state.open.saturating_sub(expired.len());
            self.open.store(state.open as i64, Ordering::Relaxed);
        }
        expired
    }

    fn arm_reaper_locked(self: &Arc<Self>, state: &mut ReaderState) {
        if state.reaper_armed || state.closed || state.idle.is_empty() || state.idle_timeout.is_none()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        state.reaper_armed = true;
        let weak = Arc::downgrade(self);
        handle.spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let (sleep_dur, dropped) = {
                    let mut st = inner.mu.lock();
                    if st.closed {
                        st.reaper_armed = false;
                        return;
                    }
                    let Some(timeout) = st.idle_timeout else {
                        st.reaper_armed = false;
                        return;
                    };
                    let dropped = inner.drain_expired_locked(&mut st, timeout);
                    if st.idle.is_empty() {
                        st.reaper_armed = false;
                        (None, dropped)
                    } else {
                        let oldest = st.idle[0].1;
                        let elapsed = Instant::now().saturating_duration_since(oldest);
                        let wait = timeout
                            .saturating_sub(elapsed)
                            .max(Duration::from_millis(1));
                        (Some(wait), dropped)
                    }
                };
                let reaped_any = !dropped.is_empty();
                drop(dropped);
                match sleep_dur {
                    Some(wait) => tokio::time::sleep(wait).await,
                    None => {
                        if reaped_any {
                            inner.profile.maybe_trim_allocator();
                        }
                        return;
                    }
                }
            }
        });
    }
}

/// RAII guard for a read-only SQLite connection checked out of a [`ReaderPool`].
pub struct ReaderGuard<'a> {
    pool: &'a ReaderPool,
    conn: Option<Connection>,
}

impl Deref for ReaderGuard<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("ReaderGuard always holds an open connection")
    }
}

impl DerefMut for ReaderGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("ReaderGuard always holds an open connection")
    }
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        let conn = self.conn.take();
        let inner = &self.pool.inner;
        if inner.profile.sqlite_shrink_on_idle() {
            if let Some(ref c) = conn {
                shrink_connection_memory(c);
            }
        }
        let mut state = inner.mu.lock();
        state.in_use = state.in_use.saturating_sub(1);
        if state.closed {
            drop(conn);
            state.open = state.open.saturating_sub(1);
            inner.open.store(state.open as i64, Ordering::Relaxed);
        } else if let Some(conn) = conn {
            state.idle.push((conn, Instant::now()));
            inner.arm_reaper_locked(&mut state);
        }
        inner.in_use.store(state.in_use as i64, Ordering::Relaxed);
        inner.cond.notify_one();
    }
}

/// Reads the `application_id` and `user_version` PRAGMAs from `conn`.
pub fn schema_id(conn: &Connection) -> Result<(u32, i32), SqliteError> {
    let raw_app: i64 = conn.query_row("PRAGMA application_id", [], |r| r.get(0))?;
    let version: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    Ok(((raw_app as i32) as u32, version))
}

/// Creates `schema_sql` in an empty database in a single transaction that also
/// records `app_id` and `version`, or validates that an existing database
/// carries the exact `app_id` and `version`. There are no upgrade steps.
pub fn ensure_schema(
    conn: &mut Connection,
    label: &str,
    app_id: u32,
    version: i32,
    schema_sql: &str,
) -> Result<(), SqliteError> {
    let (got_app, got_version) = schema_id(conn)?;
    if got_app == 0 && got_version == 0 {
        let objects: i64 =
            conn.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))?;
        if objects == 0 {
            let tx = begin_immediate(conn)?;
            tx.execute_batch(schema_sql)?;
            tx.execute_batch(&format!(
                "PRAGMA application_id = {};\nPRAGMA user_version = {};",
                app_id as i32, version
            ))?;
            tx.commit()?;
            return Ok(());
        }
    }
    check_schema_values(label, app_id, version, got_app, got_version)
}

/// Reads `application_id` and `user_version` from `conn` and verifies an exact
/// match with `app_id` and `version`.
pub fn check_schema(
    conn: &Connection,
    label: &str,
    app_id: u32,
    version: i32,
) -> Result<(), SqliteError> {
    let (got_app, got_version) = schema_id(conn)?;
    check_schema_values(label, app_id, version, got_app, got_version)
}

fn check_schema_values(
    label: &str,
    want_app: u32,
    want_version: i32,
    got_app: u32,
    got_version: i32,
) -> Result<(), SqliteError> {
    if got_app != want_app {
        return Err(SqliteError::UnsupportedSchema(format!(
            "the {label} database was not created by minicrond 0.6 or later (application_id {got_app:#x}, schema {got_version}); pre-0.6 development databases cannot be upgraded, remove the data directory"
        )));
    }
    if got_version > want_version {
        return Err(SqliteError::UnsupportedSchema(format!(
            "{label} database schema {got_version} is newer than supported schema {want_version}"
        )));
    }
    if got_version != want_version {
        return Err(SqliteError::UnsupportedSchema(format!(
            "{label} database schema {got_version} is not supported (want {want_version})"
        )));
    }
    Ok(())
}

/// Reports whether `err` is an SQLite constraint violation (`SQLITE_CONSTRAINT`,
/// primary code 19, including all extended codes), as opposed to the database
/// being unavailable (full, read-only, busy, I/O error, closed).
pub fn is_constraint(err: &rusqlite::Error) -> bool {
    match err {
        rusqlite::Error::SqliteFailure(ffi_err, _) => {
            ffi_err.code == ErrorCode::ConstraintViolation
                || (ffi_err.extended_code.get() & 0xff) == rusqlite::ffi::SQLITE_CONSTRAINT
        }
        _ => false,
    }
}

/// Reports whether `err` indicates that SQLite could not acquire a lock
/// (`SQLITE_BUSY` / `SQLITE_LOCKED` or matching message).
pub fn is_busy(err: &rusqlite::Error) -> bool {
    if let rusqlite::Error::SqliteFailure(ffi_err, msg) = err {
        if matches!(
            ffi_err.code,
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
        ) || (ffi_err.extended_code.get() & 0xff) == rusqlite::ffi::SQLITE_BUSY
            || (ffi_err.extended_code.get() & 0xff) == rusqlite::ffi::SQLITE_LOCKED
        {
            return true;
        }
        if let Some(m) = msg {
            if m.contains("database is locked")
                || m.contains("database is busy")
                || m.contains("SQLITE_BUSY")
            {
                return true;
            }
        }
    }
    let text = err.to_string();
    text.contains("database is locked")
        || text.contains("database is busy")
        || text.contains("SQLITE_BUSY")
}

/// Removes group and other permission bits (`0o077`) from `path` without adding
/// owner permissions, doing nothing if already private or if the file does not
/// exist or resides on read-only storage.
#[cfg(unix)]
pub fn strip_group_other_perms(path: &Path) {
    use std::os::unix::fs::PermissionsExt;

    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    let perm = meta.permissions().mode() & 0o777;
    if perm & 0o077 == 0 {
        return;
    }
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(perm & !0o077));
}

#[cfg(not(unix))]
pub fn strip_group_other_perms(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;
    use tempfile::TempDir;

    fn query_pragma_i64(conn: &Connection, name: &str) -> i64 {
        conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))
            .expect("query pragma")
    }

    #[test]
    fn options_sync_mode_and_full() {
        let def = Options::default();
        assert_eq!(def.sync_mode(), "FULL");
        assert!(def.sync_full());

        let normal_lower = Options {
            synchronous: "normal".to_string(),
            ..Options::default()
        };
        assert_eq!(normal_lower.sync_mode(), "NORMAL");
        assert!(!normal_lower.sync_full());

        let normal_upper = Options {
            synchronous: "NORMAL".to_string(),
            ..Options::default()
        };
        assert_eq!(normal_upper.sync_mode(), "NORMAL");
        assert!(!normal_upper.sync_full());

        let normal_mixed = Options {
            synchronous: "NoRmAl".to_string(),
            ..Options::default()
        };
        assert_eq!(normal_mixed.sync_mode(), "NORMAL");
        assert!(!normal_mixed.sync_full());

        let other = Options {
            synchronous: "full".to_string(),
            ..Options::default()
        };
        assert_eq!(other.sync_mode(), "FULL");
        assert!(other.sync_full());
    }

    #[test]
    fn open_paths_with_reserved_uri_chars_and_pragmas() {
        let dir = TempDir::new().unwrap();
        let reserved = dir.path().join("reserved ?#% space.db");

        let pool = WriterPool::open(&reserved, Options::default()).unwrap();
        assert!(reserved.exists(), "database not created at literal path");

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            assert_eq!(query_pragma_i64(conn, "foreign_keys"), 1);
            assert_eq!(query_pragma_i64(conn, "synchronous"), 2); // FULL
            assert_eq!(query_pragma_i64(conn, "temp_store"), 2); // MEMORY
            assert_eq!(query_pragma_i64(conn, "busy_timeout"), 5000);
            assert_eq!(
                query_pragma_i64(conn, "journal_size_limit"),
                JOURNAL_SIZE_LIMIT
            );
            conn.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (42);")?;
            Ok(())
        })
        .unwrap();

        // ReaderPool and immutable ReaderPool also handle the reserved filename.
        let rpool = ReaderPool::open_reader(&reserved).unwrap();
        rpool
            .with_conn(|conn| -> Result<(), SqliteError> {
                assert_eq!(query_pragma_i64(conn, "query_only"), 1);
                assert_eq!(query_pragma_i64(conn, "temp_store"), 2); // MEMORY
                assert_eq!(query_pragma_i64(conn, "foreign_keys"), 1);
                assert_eq!(query_pragma_i64(conn, "busy_timeout"), 5000);
                let val: i64 = conn.query_row("SELECT id FROM t", [], |r| r.get(0))?;
                assert_eq!(val, 42);
                Ok(())
            })
            .unwrap();
        rpool.close();

        pool.close();

        let ipool = ReaderPool::open_immutable(&reserved).unwrap();
        ipool
            .with_conn(|conn| -> Result<(), SqliteError> {
                assert_eq!(query_pragma_i64(conn, "temp_store"), 2); // MEMORY
                assert_eq!(query_pragma_i64(conn, "foreign_keys"), 1);
                let val: i64 = conn.query_row("SELECT id FROM t", [], |r| r.get(0))?;
                assert_eq!(val, 42);
                Ok(())
            })
            .unwrap();
        ipool.close();
    }

    #[test]
    fn writer_normal_synchronous_and_discard_reopen() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("discard.db");

        let pool = WriterPool::open(
            &path,
            Options {
                synchronous: "normal".to_string(),
                ..Options::default()
            },
        )
        .unwrap();
        assert!(!pool.sync_full());

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            assert_eq!(query_pragma_i64(conn, "synchronous"), 1); // NORMAL
            Ok(())
        })
        .unwrap();
        pool.close();

        // Now open with FULL, temporarily alter pragmas, and discard on simulated restore failure.
        let pool = WriterPool::open(&path, Options::default()).unwrap();
        assert_eq!(pool.stats().open, 1);

        let res: Result<(), SqliteError> = pool.with_conn_discard_on_bad(|conn, discard| {
            conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 100;")?;
            assert_eq!(query_pragma_i64(conn, "synchronous"), 1);
            assert_eq!(query_pragma_i64(conn, "busy_timeout"), 100);
            // Simulate restore failure -> discard connection.
            *discard = true;
            Ok(())
        });
        res.unwrap();

        // Connection should now be closed and removed until lazily reopened.
        let st = pool.stats();
        assert_eq!(st.open, 0);
        assert_eq!(st.in_use, 0);

        // Next call lazily reopens with clean default pragmas!
        pool.with_conn(|conn| -> Result<(), SqliteError> {
            assert_eq!(query_pragma_i64(conn, "synchronous"), 2); // FULL restored
            assert_eq!(query_pragma_i64(conn, "busy_timeout"), 5000); // 5000 restored
            assert_eq!(query_pragma_i64(conn, "foreign_keys"), 1);
            assert_eq!(
                query_pragma_i64(conn, "journal_size_limit"),
                JOURNAL_SIZE_LIMIT
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(pool.stats().open, 1);

        // Closing prevents subsequent checkouts.
        pool.close();
        assert_eq!(pool.stats().open, 0);
        assert!(matches!(pool.lock(), Err(SqliteError::Closed)));
    }

    #[test]
    fn writer_begin_immediate_transaction() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("tx.db");
        let pool = WriterPool::open(&path, Options::default()).unwrap();

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            conn.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT);")?;
            let tx = WriterPool::begin_immediate(conn)?;
            tx.execute("INSERT INTO items (id, v) VALUES (1, 'ok')", [])?;
            tx.commit()?;

            let v: String = conn.query_row("SELECT v FROM items WHERE id = 1", [], |r| r.get(0))?;
            assert_eq!(v, "ok");
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn reader_pool_read_only_and_immutable_on_ro_dir() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("ro.db");

        {
            let w = WriterPool::open(&path, Options::default()).unwrap();
            w.with_conn(|conn| -> Result<(), SqliteError> {
                conn.execute_batch(
                    "PRAGMA journal_mode = WAL;\n\
                     CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT);\n\
                     INSERT INTO kv VALUES ('hello', 'world');",
                )?;
                Ok(())
            })
            .unwrap();
            w.close();
        }

        // Standard reader refuses writes.
        let r = ReaderPool::open_reader(&path).unwrap();
        {
            let conn = r.get().unwrap();
            let err = conn
                .execute("INSERT INTO kv VALUES ('x', 'y')", [])
                .unwrap_err();
            assert!(!is_constraint(&err));
            let val: String =
                conn.query_row("SELECT v FROM kv WHERE k = 'hello'", [], |row| row.get(0))
                    .unwrap();
            assert_eq!(val, "world");
        }
        r.close();
        assert!(matches!(r.get(), Err(SqliteError::Closed)));

        // Remove -shm and -wal (after checkpoint/close) and make directory read-only
        // to prove open_immutable works without writing -shm.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::remove_file(format!("{}-shm", path.display()));
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();

            let imm = ReaderPool::open_immutable(&path).unwrap();
            let conn = imm.get().unwrap();
            let val: String =
                conn.query_row("SELECT v FROM kv WHERE k = 'hello'", [], |row| row.get(0))
                    .unwrap();
            assert_eq!(val, "world");
            assert!(conn
                .execute("INSERT INTO kv VALUES ('nope', 'ro')", [])
                .is_err());
            drop(conn);
            imm.close();

            // Restore permissions so TempDir cleanup succeeds.
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }

    #[test]
    fn ensure_and_check_schema_cases() {
        let dir = TempDir::new().unwrap();

        // 1. Fresh DB: creates schema and sets application_id + user_version atomically.
        let fresh = dir.path().join("fresh.db");
        let pool = WriterPool::open(&fresh, Options::default()).unwrap();
        pool.with_conn(|conn| {
            ensure_schema(
                conn,
                "metadata",
                METADATA_APP_ID,
                SCHEMA_VERSION,
                "CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);",
            )?;
            let (app, ver) = schema_id(conn)?;
            assert_eq!(app, METADATA_APP_ID);
            assert_eq!(ver, SCHEMA_VERSION);

            // Re-running ensure_schema on an already initialized matching DB succeeds.
            ensure_schema(
                conn,
                "metadata",
                METADATA_APP_ID,
                SCHEMA_VERSION,
                "CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);",
            )?;
            check_schema(conn, "metadata", METADATA_APP_ID, SCHEMA_VERSION)?;
            Ok::<_, SqliteError>(())
        })
        .unwrap();

        // 2. Wrong application_id (e.g. log DB opened as metadata DB).
        pool.with_conn(|conn| {
            let err = check_schema(conn, "log", LOG_APP_ID, SCHEMA_VERSION).unwrap_err();
            assert!(err.is_unsupported_schema());
            assert!(err.to_string().contains("pre-0.6"));
            Ok::<_, SqliteError>(())
        })
        .unwrap();

        // 3. Newer schema version.
        pool.with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 99;")?;
            let err = ensure_schema(conn, "metadata", METADATA_APP_ID, SCHEMA_VERSION, "")
                .unwrap_err();
            assert!(err.is_unsupported_schema());
            assert!(err.to_string().contains("newer than supported"));
            Ok::<_, SqliteError>(())
        })
        .unwrap();

        // 4. Older/different schema version with matching app_id.
        pool.with_conn(|conn| {
            conn.execute_batch("PRAGMA user_version = 0;")?;
            let err = ensure_schema(conn, "metadata", METADATA_APP_ID, SCHEMA_VERSION, "")
                .unwrap_err();
            assert!(err.is_unsupported_schema());
            assert!(err.to_string().contains("not supported (want 1)"));
            Ok::<_, SqliteError>(())
        })
        .unwrap();
        pool.close();

        // 5. Pre-0.6 DB (tables exist, user_version set, application_id = 0).
        let pre06 = dir.path().join("pre06.db");
        let pool2 = WriterPool::open(&pre06, Options::default()).unwrap();
        pool2
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE meta (k TEXT PRIMARY KEY); PRAGMA user_version = 4;",
                )?;
                let err = ensure_schema(conn, "metadata", METADATA_APP_ID, SCHEMA_VERSION, "")
                    .unwrap_err();
                assert!(err.is_unsupported_schema());
                assert!(err.to_string().contains("pre-0.6"));
                Ok::<_, SqliteError>(())
            })
            .unwrap();
        pool2.close();

        // 6. Foreign DB (tables exist, application_id = 0, user_version = 0).
        let foreign = dir.path().join("foreign.db");
        let pool3 = WriterPool::open(&foreign, Options::default()).unwrap();
        pool3
            .with_conn(|conn| {
                conn.execute_batch("CREATE TABLE other (id INTEGER);")?;
                let err = ensure_schema(conn, "metadata", METADATA_APP_ID, SCHEMA_VERSION, "")
                    .unwrap_err();
                assert!(err.is_unsupported_schema());
                assert!(err.to_string().contains("pre-0.6"));
                Ok::<_, SqliteError>(())
            })
            .unwrap();
        pool3.close();
    }

    #[test]
    fn is_constraint_and_is_busy_detection() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("errors.db");
        let pool = WriterPool::open(&path, Options::default()).unwrap();

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            conn.execute_batch(
                "PRAGMA journal_mode = WAL;\n\
                 CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);",
            )?;
            conn.execute("INSERT INTO u (id, name) VALUES (1, 'a')", [])?;

            // PRIMARY KEY violation -> SQLITE_CONSTRAINT_PRIMARYKEY (extended code 1555).
            let pk_err = conn
                .execute("INSERT INTO u (id, name) VALUES (1, 'b')", [])
                .unwrap_err();
            assert!(is_constraint(&pk_err), "expected constraint: {pk_err:?}");
            assert!(!is_busy(&pk_err));

            // UNIQUE violation -> SQLITE_CONSTRAINT_UNIQUE (extended code 2067).
            let uniq_err = conn
                .execute("INSERT INTO u (id, name) VALUES (2, 'a')", [])
                .unwrap_err();
            assert!(is_constraint(&uniq_err), "expected constraint: {uniq_err:?}");

            // NOT NULL violation -> SQLITE_CONSTRAINT_NOTNULL.
            let nn_err = conn
                .execute("INSERT INTO u (id, name) VALUES (3, NULL)", [])
                .unwrap_err();
            assert!(is_constraint(&nn_err), "expected constraint: {nn_err:?}");

            Ok(())
        })
        .unwrap();

        // Busy detection: hold an exclusive write transaction on a second writer
        // while the first writer has busy_timeout = 0.
        let locker = WriterPool::open(&path, Options::default()).unwrap();
        let mut locker_guard = locker.lock().unwrap();
        let tx = WriterPool::begin_immediate(&mut locker_guard).unwrap();

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            conn.execute_batch("PRAGMA busy_timeout = 0;")?;
            let busy_err = WriterPool::begin_immediate(conn).unwrap_err();
            assert!(is_busy(&busy_err), "expected busy: {busy_err:?}");
            assert!(!is_constraint(&busy_err));
            Ok(())
        })
        .unwrap();

        drop(tx);
        drop(locker_guard);
        locker.close();
        pool.close();
    }

    #[test]
    fn pool_stats_track_contention_and_json_fields() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("stats.db");
        let writer = Arc::new(WriterPool::open(&path, Options::default()).unwrap());
        writer
            .with_conn(|c| -> Result<(), SqliteError> {
                c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x INT);")?;
                Ok(())
            })
            .unwrap();

        // Uncontended checkout has wait_count == 0.
        {
            let _g = writer.lock().unwrap();
            let st = writer.stats();
            assert_eq!(st.open, 1);
            assert_eq!(st.in_use, 1);
            assert_eq!(st.wait_count, 0);
            assert_eq!(st.wait_ms, 0);
        }
        assert_eq!(writer.stats().in_use, 0);

        // Contended writer checkout increments wait_count and wait_ms.
        let barrier = Arc::new(Barrier::new(2));
        let w2 = Arc::clone(&writer);
        let b2 = Arc::clone(&barrier);
        let holder = thread::spawn(move || {
            let _g = w2.lock().unwrap();
            b2.wait();
            thread::sleep(Duration::from_millis(25));
        });
        barrier.wait();
        {
            let _g = writer.lock().unwrap();
        }
        holder.join().unwrap();
        let wst = writer.stats();
        assert_eq!(wst.wait_count, 1);
        assert!(wst.wait_ms >= 10, "expected wait_ms >= 10, got {}", wst.wait_ms);

        // JSON serialization matches Go diagnostics.databases contract.
        let json: serde_json::Value = serde_json::to_value(&wst).unwrap();
        let obj = json.as_object().unwrap();
        assert!(obj.contains_key("open"));
        assert!(obj.contains_key("in_use"));
        assert!(obj.contains_key("wait_count"));
        assert!(obj.contains_key("wait_ms"));
        assert_eq!(obj.len(), 4);

        // ReaderPool contention beyond READER_CONNS (4).
        let reader = Arc::new(ReaderPool::open_reader(&path).unwrap());
        let mut guards = Vec::new();
        for _ in 0..READER_CONNS {
            guards.push(reader.get().unwrap());
        }
        let rst = reader.stats();
        assert_eq!(rst.open, READER_CONNS as i64);
        assert_eq!(rst.in_use, READER_CONNS as i64);
        assert_eq!(rst.wait_count, 0);

        let r2 = Arc::clone(&reader);
        let waiter = thread::spawn(move || {
            let _g = r2.get().unwrap();
        });
        thread::sleep(Duration::from_millis(25));
        // Release one reader connection -> wakes waiter.
        guards.pop();
        waiter.join().unwrap();

        let rst2 = reader.stats();
        assert_eq!(rst2.wait_count, 1);
        assert!(
            rst2.wait_ms >= 10,
            "expected reader wait_ms >= 10, got {}",
            rst2.wait_ms
        );
        drop(guards);
        assert_eq!(reader.stats().in_use, 0);
        reader.close();
        writer.close();
    }

    #[test]
    fn strip_group_other_perms_behavior() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("does-not-exist");
        // Ignoring missing files should not panic.
        strip_group_other_perms(&missing);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            // Strips group/other bits without adding owner bits.
            let f = dir.path().join("sample.db");
            std::fs::write(&f, b"").unwrap();
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o444)).unwrap();
            strip_group_other_perms(&f);
            let mode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o400);

            // Already private stays untouched.
            std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
            strip_group_other_perms(&f);
            let mode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn build_sqlite_uri_encodes_reserved_chars() {
        let uri = build_sqlite_uri(Path::new("/tmp/a?b#c%20d e.db"), Some("mode=ro&immutable=1"))
            .unwrap();
        assert_eq!(
            uri,
            "file:/tmp/a%3Fb%23c%2520d%20e.db?mode=ro&immutable=1"
        );

        // Relative path resolves against current_dir into an absolute file: URI.
        let rel = build_sqlite_uri(Path::new("relative ?#.db"), None).unwrap();
        assert!(rel.starts_with("file:/"), "expected absolute file URI, got {rel}");
        assert!(rel.ends_with("/relative%20%3F%23.db"), "got {rel}");
    }

    #[test]
    fn writer_discard_on_panic_reopens_clean_pragmas() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("panic_discard.db");
        let pool = WriterPool::open(&path, Options::default()).unwrap();

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _: Result<(), SqliteError> = pool.with_conn_discard_on_bad(|conn, _discard| {
                conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 50;")?;
                panic!("simulated panic before restoring pragmas");
            });
        }));
        assert!(panicked.is_err());

        // Connection must have been discarded and in_use reset to 0.
        let st = pool.stats();
        assert_eq!(st.open, 0);
        assert_eq!(st.in_use, 0);

        // Subsequent checkout lazily reopens with full default pragmas.
        pool.with_conn(|conn| -> Result<(), SqliteError> {
            assert_eq!(query_pragma_i64(conn, "synchronous"), 2);
            assert_eq!(query_pragma_i64(conn, "busy_timeout"), 5000);
            Ok(())
        })
        .unwrap();
        assert_eq!(pool.stats().open, 1);
        pool.close();
    }

    #[test]
    fn reader_close_wakes_blocked_waiter() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wake_close.db");
        let w = WriterPool::open(&path, Options::default()).unwrap();
        w.with_conn(|c| -> Result<(), SqliteError> {
            c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x INT);")?;
            Ok(())
        })
        .unwrap();

        let reader = Arc::new(ReaderPool::open_reader(&path).unwrap());
        let mut guards = Vec::new();
        for _ in 0..READER_CONNS {
            guards.push(reader.get().unwrap());
        }

        let r2 = Arc::clone(&reader);
        let waiter = thread::spawn(move || r2.get().map(|_| ()));
        thread::sleep(Duration::from_millis(20));

        // Closing wakes the blocked waiter immediately with SqliteError::Closed.
        reader.close();
        let res = waiter.join().unwrap();
        assert!(matches!(res, Err(SqliteError::Closed)));

        // Dropping previously checked-out guards closes them cleanly without panicking.
        drop(guards);
        let st = reader.stats();
        assert_eq!(st.open, 0);
        assert_eq!(st.in_use, 0);
        w.close();
    }

    #[test]
    fn ensure_schema_rolls_back_on_invalid_ddl() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("bad_ddl.db");
        let pool = WriterPool::open(&path, Options::default()).unwrap();

        pool.with_conn(|conn| -> Result<(), SqliteError> {
            let err = ensure_schema(
                conn,
                "metadata",
                METADATA_APP_ID,
                SCHEMA_VERSION,
                "CREATE TABLE ok (id INT); THIS IS INVALID SQL;",
            )
            .unwrap_err();
            assert!(!err.is_unsupported_schema());

            // Must have rolled back completely so DB is still empty with app_id=0, version=0.
            let (app, ver) = schema_id(conn)?;
            assert_eq!(app, 0);
            assert_eq!(ver, 0);
            let objects: i64 =
                conn.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))?;
            assert_eq!(objects, 0);
            Ok(())
        })
        .unwrap();
        pool.close();
    }

    #[test]
    fn writer_take_return_sync_mode_tracking_and_discard() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sync_track.db");
        let pool = WriterPool::open(&path, Options::default()).unwrap();

        // Checkout returns Full by default; switching to Normal and returning
        // Normal must restore Full when a subsequent lock() caller checks out.
        let (conn, mode) = pool.take_conn().unwrap();
        assert_eq!(mode, SyncMode::Full);
        assert_eq!(pool.stats().in_use, 1);
        conn.execute_batch("PRAGMA synchronous = NORMAL;").unwrap();
        assert_eq!(query_pragma_i64(&conn, "synchronous"), 1);
        pool.return_conn(Some(conn), SyncMode::Normal);
        assert_eq!(pool.stats().in_use, 0);
        assert_eq!(pool.stats().open, 1);

        // Cold lock() restores FULL automatically.
        pool.with_conn(|conn| -> Result<(), SqliteError> {
            assert_eq!(query_pragma_i64(conn, "synchronous"), 2);
            Ok(())
        })
        .unwrap();

        // Returning None discards the connection and next take_conn reopens clean.
        let (conn2, mode2) = pool.take_conn().unwrap();
        assert_eq!(mode2, SyncMode::Full);
        drop(conn2);
        pool.return_conn(None, SyncMode::Full);
        assert_eq!(pool.stats().open, 0);
        assert_eq!(pool.stats().in_use, 0);

        let (conn3, mode3) = pool.take_conn().unwrap();
        assert_eq!(mode3, SyncMode::Full);
        assert_eq!(query_pragma_i64(&conn3, "synchronous"), 2);
        assert_eq!(query_pragma_i64(&conn3, "temp_store"), 2);
        pool.return_conn(Some(conn3), SyncMode::Full);
        assert_eq!(pool.stats().open, 1);
        assert_eq!(pool.stats().in_use, 0);

        pool.close();
        assert!(matches!(pool.take_conn(), Err(SqliteError::Closed)));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn minimal_profile_pragmas_lazy_reader_and_idle_reaper() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("minimal.db");

        let wpool = WriterPool::open(&path, Options::with_profile("full", Profile::Minimal)).unwrap();
        wpool
            .with_conn(|conn| -> Result<(), SqliteError> {
                assert_eq!(query_pragma_i64(conn, "cache_size"), -512);
                assert_eq!(query_pragma_i64(conn, "wal_autocheckpoint"), 250);
                assert_eq!(query_pragma_i64(conn, "journal_size_limit"), 4 << 20);
                conn.execute_batch(
                    "PRAGMA journal_mode = WAL; CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1);",
                )?;
                Ok(())
            })
            .unwrap();
        wpool.shrink_memory();

        // Lazy reader starts with 0 open connections.
        let rpool = ReaderPool::open_reader_with_profile(&path, Profile::Minimal).unwrap();
        rpool.set_idle_timeout(Some(Duration::from_millis(60)));
        assert_eq!(rpool.stats().open, 0);

        {
            let g1 = rpool.get().unwrap();
            assert_eq!(query_pragma_i64(&g1, "cache_size"), -256);
            let g2 = rpool.get().unwrap();
            assert_eq!(rpool.stats().open, 2);
            assert_eq!(rpool.stats().in_use, 2);
            let v: i64 = g2.query_row("SELECT id FROM items", [], |r| r.get(0)).unwrap();
            assert_eq!(v, 1);
        }
        assert_eq!(rpool.stats().in_use, 0);
        assert_eq!(rpool.stats().open, 2);

        // Background async reaper closes idle connections automatically.
        let deadline = Instant::now() + Duration::from_secs(2);
        while rpool.stats().open > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(rpool.stats().open, 0, "idle readers must be reaped to 0");

        // Reopens cleanly on the next read after being reaped.
        let v: i64 = rpool
            .with_conn(|conn| -> Result<i64, SqliteError> {
                Ok(conn.query_row("SELECT id FROM items", [], |r| r.get(0))?)
            })
            .unwrap();
        assert_eq!(v, 1);
        assert_eq!(rpool.close_idle(), 1);
        assert_eq!(rpool.stats().open, 0);

        rpool.close();
        wpool.close();
    }
}
