//! Long-term log archive SQLite database (`minicrond-logs.db`).
//!
//! Ported from Go's `internal/logdb/` (`logdb.go`, `disk.go`).
//! Owns a single writer connection and a bounded read-only pool so API reads
//! and downloads never queue behind archival or pruning, and vice versa.

use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rusqlite::{params, params_from_iter, Connection, Transaction};
use tokio_util::sync::CancellationToken;

use crate::sqlite::{self, PoolStats, ReaderPool, SqliteError, WriterPool};

/// Current schema version of `minicrond-logs.db`.
pub const SCHEMA_VERSION: i32 = sqlite::SCHEMA_VERSION;

/// SQLite `application_id` stored in the header of `minicrond-logs.db` (`"MCRL"`).
pub const APPLICATION_ID: u32 = sqlite::LOG_APP_ID;

/// Directory next to `minicrond-logs.db` that holds archived external file chunks (ADR-20).
pub const FILES_DIR_NAME: &str = "log-archive";

/// Archive and deletion transactions wait for the SQLite write lock in short
/// slices and retry so shutdown/cancellation interrupts lock waits promptly.
const BUSY_SLICE: Duration = Duration::from_millis(100);
const BUSY_TOTAL: Duration = Duration::from_secs(5);

/// Bounds each prune transaction so archival and reads interleave cleanly.
const PRUNE_BATCH: usize = 256;

/// Batch size for `delete_runs` IN-clauses within a single transaction.
const DELETE_RUNS_BATCH: usize = 128;

/// Schema for `minicrond-logs.db`.
///
/// A file chunk (ADR-20) has `file_bytes > 0` and an empty `blob`. The partial
/// index keeps the file byte total and per-run file lookups proportional to
/// file chunks only.
const SCHEMA: &str = r#"
CREATE TABLE log_runs (
 run_id TEXT PRIMARY KEY,
 job TEXT NOT NULL DEFAULT '',
 kind TEXT NOT NULL DEFAULT '',
 created_us INTEGER NOT NULL,
 updated_us INTEGER NOT NULL
);
CREATE TABLE log_chunks (
 run_id TEXT NOT NULL REFERENCES log_runs(run_id) ON DELETE CASCADE,
 number INTEGER NOT NULL,
 first_seq INTEGER NOT NULL,
 last_seq INTEGER NOT NULL,
 raw_bytes INTEGER NOT NULL,
 archived_us INTEGER NOT NULL,
 blob BLOB NOT NULL,
 file_bytes INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(run_id, number)
);
CREATE INDEX idx_log_chunks_seq ON log_chunks(run_id, last_seq);
CREATE INDEX idx_log_chunks_archived ON log_chunks(archived_us);
CREATE INDEX idx_log_chunks_files ON log_chunks(run_id, number, file_bytes) WHERE file_bytes>0;
"#;

const PUT_RUN_SQL: &str = "INSERT INTO log_runs(run_id,job,kind,created_us,updated_us) VALUES(?,?,?,?,?)
 ON CONFLICT(run_id) DO UPDATE SET job=COALESCE(NULLIF(excluded.job,''),log_runs.job),
 kind=COALESCE(NULLIF(excluded.kind,''),log_runs.kind), updated_us=excluded.updated_us";

const PUT_CHUNK_SQL: &str = "INSERT INTO log_chunks(run_id,number,first_seq,last_seq,raw_bytes,archived_us,blob,file_bytes) VALUES(?,?,?,?,?,?,?,?)
 ON CONFLICT(run_id,number) DO UPDATE SET first_seq=excluded.first_seq,last_seq=excluded.last_seq,raw_bytes=excluded.raw_bytes,blob=excluded.blob,file_bytes=excluded.file_bytes";

/// Sequence-oriented cursor query: `idx_log_chunks_seq(run_id, last_seq)`
/// answers both the range condition and ordering without a sort or scan of
/// earlier chunks.
const EACH_CHUNK_QUERY: &str = "SELECT number,first_seq,last_seq,raw_bytes,blob,file_bytes FROM log_chunks WHERE run_id=? AND last_seq>? ORDER BY last_seq LIMIT 1";

/// Errors returned by [`LogDb`] operations.
#[derive(Debug, thiserror::Error)]
pub enum LogDbError {
    #[error("operation canceled")]
    Canceled,
    #[error("invalid run id {0:?}")]
    InvalidRunId(String),
    #[error(transparent)]
    Sqlite(#[from] SqliteError),
    #[error(transparent)]
    Rusqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Other(String),
}

impl LogDbError {
    /// Reports whether this error represents cancellation.
    pub fn is_canceled(&self) -> bool {
        matches!(self, LogDbError::Canceled)
    }

    /// Reports whether this error indicates an unsupported database schema.
    pub fn is_unsupported_schema(&self) -> bool {
        matches!(self, LogDbError::Sqlite(e) if e.is_unsupported_schema())
    }

    /// Reports whether this error indicates SQLite lock contention.
    pub fn is_busy(&self) -> bool {
        match self {
            LogDbError::Rusqlite(e) => sqlite::is_busy(e),
            LogDbError::Sqlite(SqliteError::Rusqlite(e)) => sqlite::is_busy(e),
            _ => false,
        }
    }
}

/// One sealed, compressed stream of log frames as produced by the logstore
/// file writer.
///
/// Large chunks (ADR-20) are archived as files under `log-archive/`: their row
/// keeps the sequence range and `file_bytes > 0`, `blob` is empty, and the
/// compressed stream lives at [`LogDb::chunk_path`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Chunk {
    pub number: i32,
    pub first: u64,
    pub last: u64,
    pub raw_bytes: i64,
    pub blob: Vec<u8>,
    pub file_bytes: i64,
}

/// One run's share of a multi-run archive transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunBatch {
    pub run_id: String,
    pub job: String,
    pub kind: String,
    pub chunks: Vec<Chunk>,
}

/// Go-compatible alias for [`RunBatch`].
pub type RunChunks = RunBatch;

/// Outcome of a prune pass (`prune`, `prune_to_size`, or `prune_oldest`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneResult {
    /// Chunk rows deleted.
    pub chunks: i64,
    /// Compressed blob and external file bytes those rows held.
    pub bytes: i64,
    /// Runs left without any chunk and removed.
    pub runs: i64,
}

/// Archive totals reported for logging and diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveStats {
    pub runs: i64,
    pub chunks: i64,
    /// Combined blob and external file bytes across all archived chunks.
    pub blob_bytes: i64,
}

#[derive(Clone, Debug)]
struct FileRef {
    run: String,
    number: i32,
}

/// Long-term log archive backed by `minicrond-logs.db` and `log-archive/`.
pub struct LogDb {
    db: WriterPool,
    rdb: ReaderPool,
    path: PathBuf,
    files: PathBuf,
    #[cfg(test)]
    fail_restore_busy_timeout: std::sync::atomic::AtomicBool,
}

impl LogDb {
    /// Creates or opens `<data_dir>/minicrond-logs.db`.
    pub fn open(data_dir: impl AsRef<Path>, opt: sqlite::Options) -> Result<Arc<Self>, LogDbError> {
        let data_dir = data_dir.as_ref();
        create_dir_0700(data_dir)?;

        let path = data_dir.join("minicrond-logs.db");
        let files = data_dir.join(FILES_DIR_NAME);
        let profile = opt.profile;
        let db = WriterPool::open(&path, opt)?;

        if let Err(err) = init_schema(&db) {
            db.close();
            return Err(err);
        }

        let rdb = match ReaderPool::open_reader_with_profile(&path, profile) {
            Ok(pool) => pool,
            Err(err) => {
                db.close();
                return Err(err.into());
            }
        };

        for p in [
            path.clone(),
            suffix_path(&path, "-wal"),
            suffix_path(&path, "-shm"),
        ] {
            if let Err(err) = chmod_0600(&p) {
                rdb.close();
                db.close();
                return Err(err.into());
            }
        }

        Ok(Arc::new(Self {
            db,
            rdb,
            path,
            files,
            #[cfg(test)]
            fail_restore_busy_timeout: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    /// Closes the reader pool and writer connection.
    pub fn close(&self) {
        self.rdb.close();
        self.db.close();
    }

    /// Releases unused SQLite page-cache memory and closes idle read-only
    /// connections when background log archival goes idle.
    pub fn shrink_idle(&self) {
        self.rdb.close_idle();
        self.db.shrink_memory();
    }

    /// Reports connection pool statistics for `(writer, reader)`.
    pub fn pool_stats(&self) -> (PoolStats, PoolStats) {
        (self.db.stats(), self.rdb.stats())
    }

    /// Verifies connectivity to the writer connection.
    pub fn ping(&self) -> Result<(), LogDbError> {
        self.db.with_conn(|conn| {
            let _: i64 = conn.query_row("SELECT 1", [], |r| r.get(0))?;
            Ok(())
        })
    }

    /// Directory that holds archived external file chunks (`<data_dir>/log-archive`).
    pub fn files_dir(&self) -> PathBuf {
        self.files.clone()
    }

    /// Directory of one run's archived file chunks (`<data_dir>/log-archive/<run_id>`).
    pub fn run_files_dir(&self, run_id: &str) -> PathBuf {
        self.files.join(run_id)
    }

    /// Path where an archived external file chunk lives (`<data_dir>/log-archive/<run_id>/<number:06>.zst`).
    pub fn chunk_path(&self, run_id: &str, number: i32) -> PathBuf {
        self.files.join(run_id).join(format!("{number:06}.zst"))
    }

    /// Reports which chunk numbers of `run_id` are archived as external files.
    pub fn file_chunks(&self, run_id: &str) -> Result<HashSet<i32>, LogDbError> {
        self.rdb.with_conn(|conn| {
            let mut stmt =
                conn.prepare_cached("SELECT number FROM log_chunks WHERE run_id=? AND file_bytes>0")?;
            let mut rows = stmt.query(params![run_id])?;
            let mut out = HashSet::new();
            while let Some(row) = rows.next()? {
                out.insert(row.get(0)?);
            }
            Ok(out)
        })
    }

    /// Reports archive totals (runs, chunks, and combined blob + file bytes).
    pub fn stats(&self) -> Result<ArchiveStats, LogDbError> {
        self.rdb.with_conn(|conn| {
            let (runs, chunks, blob_bytes): (i64, i64, i64) = conn.query_row(
                "SELECT (SELECT COUNT(*) FROM log_runs), COUNT(*), COALESCE(SUM(LENGTH(blob)+file_bytes),0) FROM log_chunks",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            Ok(ArchiveStats {
                runs,
                chunks,
                blob_bytes,
            })
        })
    }

    /// Upserts chunks for a run at the current UTC time.
    pub fn put_chunks(
        &self,
        run_id: &str,
        job: &str,
        kind: &str,
        chunks: &[Chunk],
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        self.put_chunks_at(run_id, job, kind, Utc::now(), chunks, cancel)
    }

    /// Upserts chunks for a run with an explicit archive timestamp.
    ///
    /// Re-archiving the same chunk is idempotent: `archived_us` is preserved on
    /// conflict and empty `job`/`kind` values never overwrite existing metadata.
    pub fn put_chunks_at(
        &self,
        run_id: &str,
        job: &str,
        kind: &str,
        at: DateTime<Utc>,
        chunks: &[Chunk],
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        if chunks.is_empty() {
            return Ok(());
        }
        let now_us = at.timestamp_micros();
        self.write_tx(cancel, |tx| {
            put_chunks_in_tx(tx, run_id, job, kind, now_us, chunks)
        })
    }

    /// Archives several runs in one transaction at the current UTC time (ADR-20).
    pub fn put_runs(
        &self,
        batches: &[RunBatch],
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        self.put_runs_at(Utc::now(), batches, cancel)
    }

    /// Archives several runs in one transaction with an explicit archive timestamp (ADR-20).
    ///
    /// Hoists the cached `PUT_RUN_SQL` and `PUT_CHUNK_SQL` statements outside the
    /// batch loop so a 32-run batch avoids 62 redundant statement-cache lookups.
    pub fn put_runs_at(
        &self,
        at: DateTime<Utc>,
        batches: &[RunBatch],
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        if !batches.iter().any(|b| !b.chunks.is_empty()) {
            return Ok(());
        }
        let now_us = at.timestamp_micros();
        self.write_tx(cancel, |tx| {
            let mut run_stmt = tx.prepare_cached(PUT_RUN_SQL)?;
            let mut chunk_stmt = tx.prepare_cached(PUT_CHUNK_SQL)?;
            for batch in batches {
                if batch.chunks.is_empty() {
                    continue;
                }
                run_stmt.execute(params![
                    &batch.run_id,
                    &batch.job,
                    &batch.kind,
                    now_us,
                    now_us
                ])?;
                for c in &batch.chunks {
                    chunk_stmt.execute(params![
                        &batch.run_id,
                        c.number,
                        c.first as i64,
                        c.last as i64,
                        c.raw_bytes,
                        now_us,
                        c.blob.as_slice(),
                        c.file_bytes,
                    ])?;
                }
            }
            Ok(())
        })
    }

    /// Iterates archived chunks of `run_id` whose `last_seq > after`, in sequence
    /// order.
    ///
    /// Fetches one row at a time via `idx_log_chunks_seq(run_id, last_seq)` on
    /// the read-only pool and releases the reader connection BEFORE invoking `f`.
    /// Returning `Ok(false)` stops iteration without error.
    pub fn each_chunk<E, F>(
        &self,
        run_id: &str,
        after: u64,
        cancel: Option<&CancellationToken>,
        mut f: F,
    ) -> Result<(), E>
    where
        E: From<LogDbError>,
        F: FnMut(Chunk) -> Result<bool, E>,
    {
        let mut cursor = after;
        loop {
            if is_canceled(cancel) {
                return Err(LogDbError::Canceled.into());
            }
            if cursor >= i64::MAX as u64 {
                return Ok(());
            }
            let next_chunk: Option<Chunk> = self
                .rdb
                .with_conn(|conn| -> Result<Option<Chunk>, LogDbError> {
                    let mut stmt = conn.prepare_cached(EACH_CHUNK_QUERY)?;
                    let res = stmt.query_row(params![run_id, cursor as i64], |row| {
                        let first: i64 = row.get(1)?;
                        let last: i64 = row.get(2)?;
                        Ok(Chunk {
                            number: row.get(0)?,
                            first: first.max(0) as u64,
                            last: last.max(0) as u64,
                            raw_bytes: row.get(3)?,
                            blob: row.get(4)?,
                            file_bytes: row.get(5)?,
                        })
                    });
                    match res {
                        Ok(c) => Ok(Some(c)),
                        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                        Err(e) => Err(LogDbError::Rusqlite(e)),
                    }
                })
                .map_err(E::from)?;

            let Some(chunk) = next_chunk else {
                return Ok(());
            };
            let last = chunk.last;
            let keep_going = f(chunk)?;
            if !keep_going {
                return Ok(());
            }
            cursor = cursor.max(last);
        }
    }

    /// Removes a run and all of its archived chunks and external chunk files.
    pub fn delete_run(
        &self,
        run_id: &str,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        self.delete_runs(&[run_id], cancel)
    }

    /// Removes archived runs in batches of 128 within a single transaction,
    /// then removes any external file chunk directories after commit.
    pub fn delete_runs<S: AsRef<str>>(
        &self,
        run_ids: &[S],
        cancel: Option<&CancellationToken>,
    ) -> Result<(), LogDbError> {
        if run_ids.is_empty() {
            return Ok(());
        }
        for id in run_ids {
            if !valid_run_id(id.as_ref()) {
                return Err(LogDbError::InvalidRunId(id.as_ref().to_string()));
            }
        }

        let file_runs = self.write_tx(cancel, |tx| {
            let mut file_runs: Vec<String> = Vec::new();
            let mut has_files: HashSet<String> = HashSet::new();
            for page in run_ids.chunks(DELETE_RUNS_BATCH) {
                let ph = placeholders(page.len());
                let del_chunks_sql = format!(
                    "DELETE FROM log_chunks WHERE run_id IN ({ph}) RETURNING run_id, file_bytes"
                );
                {
                    let mut stmt = tx.prepare(&del_chunks_sql)?;
                    let mut rows = stmt.query(params_from_iter(page.iter().map(AsRef::as_ref)))?;
                    while let Some(row) = rows.next()? {
                        let id: String = row.get(0)?;
                        let file_bytes: i64 = row.get(1)?;
                        if file_bytes > 0 && valid_run_id(&id) && has_files.insert(id.clone()) {
                            file_runs.push(id);
                        }
                    }
                }
                let del_runs_sql = format!("DELETE FROM log_runs WHERE run_id IN ({ph})");
                tx.execute(
                    &del_runs_sql,
                    params_from_iter(page.iter().map(AsRef::as_ref)),
                )?;
            }
            Ok(file_runs)
        })?;

        for id in file_runs {
            if let Err(err) = fs::remove_dir_all(self.run_files_dir(&id)) {
                if err.kind() != ErrorKind::NotFound {
                    crate::log_error!(
                        "removing archived log files failed; the next start removes them",
                        "run" => id,
                        "error" => err
                    );
                }
            }
        }
        Ok(())
    }

    /// Applies a rolling age window to archived chunks, deleting chunks with
    /// `archived_us < before` in batches of 256, cleaning emptied runs by ID in
    /// the same transaction (ADR-25), unlinking external files after commit,
    /// and running a final empty-run sweep.
    pub fn prune(
        &self,
        before: DateTime<Utc>,
        cancel: Option<&CancellationToken>,
    ) -> Result<PruneResult, LogDbError> {
        let before_us = before.timestamp_micros();
        let mut total = PruneResult::default();
        loop {
            if is_canceled(cancel) {
                return Err(LogDbError::Canceled);
            }
            let (batch, gone) = self.write_tx(cancel, |tx| {
                let mut stmt = tx.prepare_cached(
                    "DELETE FROM log_chunks WHERE rowid IN (SELECT rowid FROM log_chunks WHERE archived_us<? LIMIT ?) RETURNING run_id, number, LENGTH(blob)+file_bytes, file_bytes",
                )?;
                let (chunks, bytes, gone, touched) =
                    scan_deleted(stmt.query(params![before_us, PRUNE_BATCH as i64])?)?;
                drop(stmt);
                let runs = delete_emptied(tx, &touched)?;
                Ok((
                    PruneResult {
                        chunks,
                        bytes,
                        runs,
                    },
                    gone,
                ))
            })?;
            self.remove_files(&gone);
            total.chunks += batch.chunks;
            total.bytes += batch.bytes;
            total.runs += batch.runs;
            if (batch.chunks as usize) < PRUNE_BATCH {
                break;
            }
        }

        // Mop up any orphaned empty log_runs rows (once-daily maintenance path only).
        let swept = self.delete_empty_runs(cancel)?;
        total.runs += swept;
        Ok(total)
    }

    /// Removes the oldest archived chunks until `(page_count - freelist_count)
    /// * page_size + SUM(file_bytes) <= max_bytes`.
    pub fn prune_to_size(
        &self,
        max_bytes: i64,
        cancel: Option<&CancellationToken>,
    ) -> Result<PruneResult, LogDbError> {
        let mut total = PruneResult::default();
        loop {
            if is_canceled(cancel) {
                return Err(LogDbError::Canceled);
            }
            let used = self.used_bytes()? + self.total_file_bytes()?;
            if used <= max_bytes {
                break;
            }
            let batch = self.delete_oldest(used - max_bytes, cancel)?;
            total.chunks += batch.chunks;
            total.bytes += batch.bytes;
            total.runs += batch.runs;
            if batch.chunks == 0 {
                break;
            }
        }
        Ok(total)
    }

    /// Deletes the oldest archived chunks (by `(archived_us, rowid)`) until at
    /// least `want_bytes` of compressed blob/file data are removed or no
    /// eligible chunk remains.
    ///
    /// Chunks for which `protect(run_id, number)` returns `true` are skipped
    /// and never counted toward `want_bytes`.
    ///
    /// Batches commit on their own, so an error comes with what was already
    /// deleted: the caller must still compact and account for it.
    pub fn prune_oldest(
        &self,
        want_bytes: i64,
        protect: impl Fn(&str, i32) -> bool,
        cancel: Option<&CancellationToken>,
    ) -> (PruneResult, Option<LogDbError>) {
        let mut res = PruneResult::default();
        // Keyset cursor visits each protected row at most once per pass.
        let mut cursor_us: i64 = i64::MIN / 2;
        let mut cursor_row: i64 = i64::MIN / 2;

        while res.bytes < want_bytes {
            if is_canceled(cancel) {
                return (res, Some(LogDbError::Canceled));
            }
            let step = self.write_tx(cancel, |tx| {
                let mut scanned: usize = 0;
                let mut next_us = cursor_us;
                let mut next_row = cursor_row;
                let mut ids: Vec<i64> = Vec::new();
                let mut batch_bytes: i64 = 0;

                {
                    let mut stmt = tx.prepare_cached(
                        "SELECT rowid, archived_us, run_id, number, LENGTH(blob)+file_bytes FROM log_chunks WHERE (archived_us, rowid) > (?, ?) ORDER BY archived_us, rowid LIMIT ?",
                    )?;
                    let mut rows = stmt.query(params![cursor_us, cursor_row, PRUNE_BATCH as i64])?;
                    while let Some(row) = rows.next()? {
                        let id: i64 = row.get(0)?;
                        let us: i64 = row.get(1)?;
                        let run_id: String = row.get(2)?;
                        let number: i32 = row.get(3)?;
                        let size: i64 = row.get(4)?;
                        scanned += 1;
                        next_us = us;
                        next_row = id;
                        if protect(&run_id, number) {
                            continue;
                        }
                        if res.bytes + batch_bytes >= want_bytes {
                            break;
                        }
                        ids.push(id);
                        batch_bytes += size;
                    }
                }

                if ids.is_empty() {
                    return Ok((PruneResult::default(), scanned, next_us, next_row, Vec::new()));
                }

                let del_sql = format!(
                    "DELETE FROM log_chunks WHERE rowid IN ({}) RETURNING run_id, number, LENGTH(blob)+file_bytes, file_bytes",
                    placeholders(ids.len())
                );
                let (chunks, deleted_bytes, gone, touched) = {
                    let mut stmt = tx.prepare(&del_sql)?;
                    let res = scan_deleted(stmt.query(params_from_iter(ids.iter()))?)?;
                    res
                };
                let runs = delete_emptied(tx, &touched)?;
                Ok((
                    PruneResult {
                        chunks,
                        bytes: deleted_bytes,
                        runs,
                    },
                    scanned,
                    next_us,
                    next_row,
                    gone,
                ))
            });
            let (batch, scanned, next_us, next_row, gone) = match step {
                Ok(step) => step,
                Err(err) => return (res, Some(err)),
            };

            self.remove_files(&gone);
            cursor_us = next_us;
            cursor_row = next_row;
            res.chunks += batch.chunks;
            res.bytes += batch.bytes;
            res.runs += batch.runs;
            if scanned == 0 {
                break;
            }
        }

        (res, None)
    }

    /// Returns `(number, ok)` where `number` is the lowest chunk number of
    /// `run_id`'s newest archived chunks holding at least `keep_bytes` of
    /// compressed data. The newest chunk is always included. `ok` is `false`
    /// when the run has no archived chunks.
    pub fn tail_start(
        &self,
        run_id: &str,
        keep_bytes: i64,
        cancel: Option<&CancellationToken>,
    ) -> Result<(i32, bool), LogDbError> {
        if is_canceled(cancel) {
            return Err(LogDbError::Canceled);
        }
        self.rdb.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT number, LENGTH(blob)+file_bytes FROM log_chunks WHERE run_id=? ORDER BY number DESC",
            )?;
            let mut rows = stmt.query(params![run_id])?;
            let mut number: i32 = 0;
            let mut ok = false;
            let mut kept: i64 = 0;
            while let Some(row) = rows.next()? {
                number = row.get(0)?;
                let size: i64 = row.get(1)?;
                ok = true;
                kept += size;
                if kept >= keep_bytes {
                    break;
                }
            }
            Ok((number, ok))
        })
    }

    /// Returns freed pages to the filesystem in 1024-page incremental vacuum
    /// steps, releasing the writer connection between EVERY step (ADR-25),
    /// followed by a final `PRAGMA wal_checkpoint(TRUNCATE)`.
    pub fn compact(&self, cancel: Option<&CancellationToken>) -> Result<(), LogDbError> {
        let mut more = true;
        while more {
            if is_canceled(cancel) {
                return Err(LogDbError::Canceled);
            }
            more = self.write_conn(cancel, |conn| vacuum_step(conn))?;
        }
        if is_canceled(cancel) {
            return Err(LogDbError::Canceled);
        }
        self.write_conn(cancel, |conn| {
            let _: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
            Ok(())
        })
    }

    /// Reports `(db_bytes, wal_bytes)` occupied on disk by `minicrond-logs.db`
    /// and its `-wal` file. A missing WAL reports `0`.
    pub fn file_bytes(&self) -> Result<(i64, i64), LogDbError> {
        let db = fs::metadata(&self.path)?.len() as i64;
        let wal = match fs::metadata(suffix_path(&self.path, "-wal")) {
            Ok(meta) => meta.len() as i64,
            Err(err) if err.kind() == ErrorKind::NotFound => 0,
            Err(err) => return Err(err.into()),
        };
        Ok((db, wal))
    }

    /// Sums the on-disk byte sizes of all regular archived chunk files under
    /// `<data_dir>/log-archive/`.
    pub fn chunk_file_bytes(&self) -> i64 {
        let Ok(runs) = fs::read_dir(&self.files) else {
            return 0;
        };
        let mut total: i64 = 0;
        for run_entry in runs.flatten() {
            let Ok(ft) = run_entry.file_type() else {
                continue;
            };
            if !ft.is_dir() {
                continue;
            }
            let Ok(files) = fs::read_dir(run_entry.path()) else {
                continue;
            };
            for file_entry in files.flatten() {
                if let Ok(meta) = file_entry.metadata() {
                    if meta.is_file() {
                        total += meta.len() as i64;
                    }
                }
            }
        }
        total
    }

    fn used_bytes(&self) -> Result<i64, LogDbError> {
        self.db.with_conn(|conn| {
            let (pages, free, size): (i64, i64, i64) = conn.query_row(
                "SELECT p.page_count, f.freelist_count, s.page_size FROM pragma_page_count() p, pragma_freelist_count() f, pragma_page_size() s",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            Ok((pages - free) * size)
        })
    }

    fn total_file_bytes(&self) -> Result<i64, LogDbError> {
        self.db.with_conn(|conn| {
            let total: i64 = conn.query_row(
                "SELECT COALESCE(SUM(file_bytes),0) FROM log_chunks WHERE file_bytes>0",
                [],
                |r| r.get(0),
            )?;
            Ok(total)
        })
    }

    fn delete_oldest(
        &self,
        excess: i64,
        cancel: Option<&CancellationToken>,
    ) -> Result<PruneResult, LogDbError> {
        let (batch, gone) = self.write_tx(cancel, |tx| {
            let mut ids: Vec<i64> = Vec::new();
            let mut freed: i64 = 0;
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT rowid, LENGTH(blob)+file_bytes FROM log_chunks ORDER BY archived_us, rowid LIMIT ?",
                )?;
                let mut rows = stmt.query(params![PRUNE_BATCH as i64])?;
                while freed < excess {
                    let Some(row) = rows.next()? else {
                        break;
                    };
                    let id: i64 = row.get(0)?;
                    let size: i64 = row.get(1)?;
                    ids.push(id);
                    freed += size;
                }
            }
            if ids.is_empty() {
                return Ok((PruneResult::default(), Vec::new()));
            }
            let del_sql = format!(
                "DELETE FROM log_chunks WHERE rowid IN ({}) RETURNING run_id, number, LENGTH(blob)+file_bytes, file_bytes",
                placeholders(ids.len())
            );
            let (chunks, bytes, gone, touched) = {
                let mut stmt = tx.prepare(&del_sql)?;
                let res = scan_deleted(stmt.query(params_from_iter(ids.iter()))?)?;
                res
            };
            let runs = delete_emptied(tx, &touched)?;
            Ok((
                PruneResult {
                    chunks,
                    bytes,
                    runs,
                },
                gone,
            ))
        })?;
        self.remove_files(&gone);
        Ok(batch)
    }

    fn delete_empty_runs(&self, cancel: Option<&CancellationToken>) -> Result<i64, LogDbError> {
        self.write_tx(cancel, |tx| {
            let n = tx.execute(
                "DELETE FROM log_runs WHERE NOT EXISTS (SELECT 1 FROM log_chunks WHERE log_chunks.run_id=log_runs.run_id)",
                [],
            )?;
            Ok(n as i64)
        })
    }

    /// Unlinks archive files of deleted file-chunk rows after their transaction
    /// commits, and then removes run directories left empty.
    fn remove_files(&self, gone: &[FileRef]) {
        if gone.is_empty() {
            return;
        }
        let mut dirs: HashSet<&str> = HashSet::new();
        for f in gone {
            if let Err(err) = fs::remove_file(self.chunk_path(&f.run, f.number)) {
                if err.kind() != ErrorKind::NotFound {
                    crate::log_error!(
                        "removing an archived log file failed; the next start removes it",
                        "run" => f.run,
                        "chunk" => f.number,
                        "error" => err
                    );
                }
            }
            dirs.insert(&f.run);
        }
        for run in dirs {
            let _ = fs::remove_dir(self.run_files_dir(run));
        }
    }

    /// Runs `f` in a `BEGIN IMMEDIATE` transaction on the writer connection
    /// with sliced 100ms busy retries up to 5s total, aborting promptly if
    /// `cancel` triggers.
    fn write_tx<T>(
        &self,
        cancel: Option<&CancellationToken>,
        mut f: impl FnMut(&Transaction<'_>) -> Result<T, LogDbError>,
    ) -> Result<T, LogDbError> {
        self.write_conn(cancel, |conn| {
            let tx = sqlite::begin_immediate(conn)?;
            let val = f(&tx)?;
            tx.commit()?;
            Ok(val)
        })
    }

    /// Runs `f` on the writer connection with a 100ms busy timeout via the
    /// direct `sqlite3_busy_timeout` C API (avoiding SQL PRAGMA parsing on
    /// every write transaction), retrying while SQLite reports busy and
    /// elapsed < 5s and not canceled, then restoring the 5000ms busy timeout
    /// (discarding the connection if restore fails).
    fn write_conn<T>(
        &self,
        cancel: Option<&CancellationToken>,
        mut f: impl FnMut(&mut Connection) -> Result<T, LogDbError>,
    ) -> Result<T, LogDbError> {
        if is_canceled(cancel) {
            return Err(LogDbError::Canceled);
        }
        self.db.with_conn_discard_on_bad(|conn, discard| {
            if is_canceled(cancel) {
                return Err(LogDbError::Canceled);
            }
            conn.busy_timeout(BUSY_SLICE)?;

            let start = Instant::now();
            let result = loop {
                let iter_start = Instant::now();
                match f(conn) {
                    Ok(v) => break Ok(v),
                    Err(err) => {
                        if !err.is_busy() {
                            break Err(err);
                        }
                        if is_canceled(cancel) {
                            break Err(LogDbError::Canceled);
                        }
                        if start.elapsed() >= BUSY_TOTAL {
                            break Err(err);
                        }
                        // Guard against tight CPU spin if a non-sleeping busy/locked error occurs.
                        if iter_start.elapsed() < Duration::from_millis(5) {
                            std::thread::sleep(Duration::from_millis(5));
                            if is_canceled(cancel) {
                                break Err(LogDbError::Canceled);
                            }
                        }
                    }
                }
            };

            if let Err(restore_err) = self.restore_busy_timeout(conn) {
                crate::log_error!(
                    "restoring the log database busy timeout failed; discarding the connection",
                    "error" => restore_err
                );
                *discard = true;
            }

            result
        })
    }

    fn restore_busy_timeout(&self, conn: &Connection) -> Result<(), LogDbError> {
        #[cfg(test)]
        if self
            .fail_restore_busy_timeout
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(LogDbError::Other("injected restore failure".to_string()));
        }
        conn.busy_timeout(BUSY_TOTAL)?;
        Ok(())
    }
}

/// Validates a run ID for safe flat-file and directory path construction (ADR-24).
/// Run IDs must be non-empty and contain none of `.`, `/`, or `\`.
pub fn valid_run_id(id: &str) -> bool {
    !id.is_empty() && !id.contains(['.', '/', '\\'])
}

fn is_canceled(cancel: Option<&CancellationToken>) -> bool {
    cancel.is_some_and(CancellationToken::is_cancelled)
}

fn init_schema(db: &WriterPool) -> Result<(), LogDbError> {
    db.with_conn(|conn| {
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            // Incremental auto-vacuum must be chosen before the file has a header,
            // which switching to WAL writes. On an existing file it is a no-op.
            conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")?;
            conn.execute_batch("PRAGMA journal_mode = WAL;")?;
        }
        sqlite::ensure_schema(conn, "log", APPLICATION_ID, SCHEMA_VERSION, SCHEMA)?;
        // Unused index from earlier builds; check read-only before running DDL
        // so warm starts issue zero unnecessary write-lock probes.
        let has_legacy_idx: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_log_runs_time')",
            [],
            |r| r.get(0),
        )?;
        if has_legacy_idx {
            if let Err(err) = conn.execute_batch("DROP INDEX IF EXISTS idx_log_runs_time;") {
                crate::log_warn!(
                    "dropping an unused log database index failed; it is retried at the next start",
                    "error" => err
                );
            }
        }
        Ok(())
    })
}

/// Runs one incremental vacuum step and reports whether another one can free
/// more pages.
fn vacuum_step(conn: &Connection) -> Result<bool, LogDbError> {
    let free: i64 = conn.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
    if free == 0 {
        return Ok(false);
    }
    {
        // The pragma frees one page per step, and `execute_batch` steps a
        // statement once: run it to its end.
        let mut stmt = conn.prepare("PRAGMA incremental_vacuum(1024)")?;
        let mut rows = stmt.query([])?;
        while rows.next()?.is_some() {}
    }
    let after: i64 = conn.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
    // No progress means auto_vacuum is off for this file.
    Ok(after > 0 && after < free)
}

fn put_chunks_in_tx(
    tx: &Transaction<'_>,
    run_id: &str,
    job: &str,
    kind: &str,
    now_us: i64,
    chunks: &[Chunk],
) -> Result<(), LogDbError> {
    {
        let mut run_stmt = tx.prepare_cached(PUT_RUN_SQL)?;
        run_stmt.execute(params![run_id, job, kind, now_us, now_us])?;
    }
    {
        let mut chunk_stmt = tx.prepare_cached(PUT_CHUNK_SQL)?;
        for c in chunks {
            chunk_stmt.execute(params![
                run_id,
                c.number,
                c.first as i64,
                c.last as i64,
                c.raw_bytes,
                now_us,
                c.blob.as_slice(),
                c.file_bytes,
            ])?;
        }
    }
    Ok(())
}

/// Collects deleted chunk counts, bytes, external file refs, and distinct
/// touched run IDs from `DELETE ... RETURNING run_id, number, LENGTH(blob)+file_bytes, file_bytes`.
fn scan_deleted(
    mut rows: rusqlite::Rows<'_>,
) -> Result<(i64, i64, Vec<FileRef>, Vec<String>), LogDbError> {
    let mut n: i64 = 0;
    let mut bytes: i64 = 0;
    let mut files: Vec<FileRef> = Vec::new();
    let mut runs: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    while let Some(row) = rows.next()? {
        let run: String = row.get(0)?;
        let number: i32 = row.get(1)?;
        let total_size: i64 = row.get(2)?;
        let file_bytes: i64 = row.get(3)?;
        n += 1;
        bytes += total_size;
        if file_bytes > 0 {
            files.push(FileRef {
                run: run.clone(),
                number,
            });
        }
        if seen.insert(run.clone()) {
            runs.push(run);
        }
    }
    Ok((n, bytes, files, runs))
}

/// Removes those of `runs` (the runs a chunk delete just touched) that have no
/// chunk left, in the same transaction (ADR-25).
fn delete_emptied(tx: &Transaction<'_>, runs: &[String]) -> Result<i64, LogDbError> {
    if runs.is_empty() {
        return Ok(0);
    }
    let sql = format!(
        "DELETE FROM log_runs WHERE run_id IN ({}) AND NOT EXISTS (SELECT 1 FROM log_chunks WHERE log_chunks.run_id=log_runs.run_id)",
        placeholders(runs.len())
    );
    let n = tx.execute(&sql, params_from_iter(runs.iter().map(String::as_str)))?;
    Ok(n as i64)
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

fn suffix_path(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

fn create_dir_0700(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().recursive(true).mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

fn chmod_0600(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        match fs::set_permissions(path, fs::Permissions::from_mode(0o600)) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration as ChronoDuration;
    use std::sync::atomic::Ordering;
    use tempfile::TempDir;

    fn open_test() -> (TempDir, Arc<LogDb>) {
        let dir = TempDir::new().unwrap();
        let ldb = LogDb::open(dir.path(), sqlite::Options::default()).unwrap();
        (dir, ldb)
    }

    fn make_chunk(number: i32, first: u64, last: u64, blob: &[u8]) -> Chunk {
        Chunk {
            number,
            first,
            last,
            raw_bytes: blob.len() as i64,
            blob: blob.to_vec(),
            file_bytes: 0,
        }
    }

    fn put_run(ldb: &LogDb, id: &str, at: DateTime<Utc>, chunks: usize, size: usize) {
        let cs: Vec<Chunk> = (0..chunks)
            .map(|i| {
                let n = (i + 1) as i32;
                let seq = (i + 1) as u64;
                make_chunk(n, seq, seq, &vec![b'x'; size])
            })
            .collect();
        ldb.put_chunks_at(id, "job", "job", at, &cs, None).unwrap();
    }

    fn put_file_chunk(ldb: &LogDb, run: &str, number: i32, size: usize, at: DateTime<Utc>) {
        fs::create_dir_all(ldb.run_files_dir(run)).unwrap();
        let data: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
        fs::write(ldb.chunk_path(run, number), data).unwrap();
        let c = Chunk {
            number,
            first: number as u64,
            last: number as u64,
            raw_bytes: size as i64,
            blob: Vec::new(),
            file_bytes: size as i64,
        };
        ldb.put_chunks_at(run, "job", "job", at, &[c], None).unwrap();
    }

    fn pragma_i64(ldb: &LogDb, name: &str) -> i64 {
        ldb.db
            .with_conn(|conn| -> Result<i64, LogDbError> {
                Ok(conn.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))?)
            })
            .unwrap()
    }

    fn run_ids(ldb: &LogDb) -> Vec<String> {
        ldb.rdb
            .with_conn(|conn| -> Result<Vec<String>, LogDbError> {
                let mut stmt = conn.prepare("SELECT run_id FROM log_runs ORDER BY run_id")?;
                let mut rows = stmt.query([])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push(row.get(0)?);
                }
                Ok(out)
            })
            .unwrap()
    }

    #[test]
    fn fresh_schema_identity_and_permissions() {
        let (dir, ldb) = open_test();
        assert_eq!(pragma_i64(&ldb, "application_id") as u32, APPLICATION_ID);
        assert_eq!(pragma_i64(&ldb, "user_version") as i32, SCHEMA_VERSION);
        assert_eq!(pragma_i64(&ldb, "auto_vacuum"), 2); // INCREMENTAL
        let jm: String = ldb
            .db
            .with_conn(|conn| -> Result<String, LogDbError> {
                Ok(conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?)
            })
            .unwrap();
        assert_eq!(jm.to_ascii_lowercase(), "wal");
        ldb.ping().unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = fs::metadata(dir.path().join("minicrond-logs.db")).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        }

        // Read pool must reject writes.
        let write_err = ldb.rdb.with_conn(|conn| -> Result<(), LogDbError> {
            conn.execute("DELETE FROM log_runs", [])?;
            Ok(())
        });
        assert!(write_err.is_err());
    }

    #[test]
    fn pre_release_schema_refused() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("minicrond-logs.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE log_runs (run_id TEXT PRIMARY KEY); PRAGMA user_version = 4;",
            )
            .unwrap();
        }
        let err = match LogDb::open(dir.path(), sqlite::Options::default()) {
            Ok(_) => panic!("expected unsupported schema error"),
            Err(err) => err,
        };
        assert!(err.is_unsupported_schema(), "got unexpected error: {err}");
    }

    #[test]
    fn put_chunks_idempotent_and_preserves_metadata_and_age() {
        let (_dir, ldb) = open_test();
        let old = Utc::now() - ChronoDuration::hours(48);
        let c1 = make_chunk(1, 1, 2, b"a");
        let c2 = make_chunk(2, 3, 4, b"b");
        let c3 = make_chunk(3, 5, 6, b"c");

        ldb.put_chunks_at("run", "worker", "worker", old, &[c1.clone(), c2.clone()], None)
            .unwrap();
        // Replaying with empty job/kind and newer time must not duplicate, erase metadata,
        // or renew archived_us on chunks 1 & 2.
        ldb.put_chunks_at("run", "", "", Utc::now(), &[c1, c2, c3], None)
            .unwrap();

        let mut numbers = Vec::new();
        ldb.each_chunk::<LogDbError, _>("run", 0, None, |c| {
            numbers.push(c.number);
            Ok(true)
        })
        .unwrap();
        assert_eq!(numbers, vec![1, 2, 3]);

        let st = ldb.stats().unwrap();
        assert_eq!(
            st,
            ArchiveStats {
                runs: 1,
                chunks: 3,
                blob_bytes: 3,
            }
        );

        let (job, kind): (String, String) = ldb
            .rdb
            .with_conn(|conn| -> Result<(String, String), LogDbError> {
                Ok(conn.query_row(
                    "SELECT job, kind FROM log_runs WHERE run_id='run'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?)
            })
            .unwrap();
        assert_eq!(job, "worker");
        assert_eq!(kind, "worker");

        // Prune chunks older than 24h: chunks 1 and 2 must be pruned (age preserved), chunk 3 stays.
        let pruned = ldb
            .prune(Utc::now() - ChronoDuration::hours(24), None)
            .unwrap();
        assert_eq!(pruned.chunks, 2);
        assert_eq!(pruned.runs, 0);
        assert_eq!(ldb.stats().unwrap().chunks, 1);
    }

    #[test]
    fn put_runs_archives_multiple_runs_atomically() {
        let (_dir, ldb) = open_test();
        let batches = vec![
            RunBatch {
                run_id: "r1".into(),
                job: "j1".into(),
                kind: "job".into(),
                chunks: vec![make_chunk(1, 1, 5, b"hello")],
            },
            RunBatch {
                run_id: "r-empty".into(),
                job: "je".into(),
                kind: "job".into(),
                chunks: vec![],
            },
            RunBatch {
                run_id: "r2".into(),
                job: "j2".into(),
                kind: "worker".into(),
                chunks: vec![
                    make_chunk(1, 1, 2, b"ab"),
                    make_chunk(2, 3, 4, b"cd"),
                ],
            },
        ];
        ldb.put_runs(&batches, None).unwrap();
        assert_eq!(run_ids(&ldb), vec!["r1", "r2"]);
        let st = ldb.stats().unwrap();
        assert_eq!(st.runs, 2);
        assert_eq!(st.chunks, 3);
        assert_eq!(st.blob_bytes, 9);
    }

    #[test]
    fn each_chunk_seeks_on_sequence_index_and_handles_all_cursors() {
        let (_dir, ldb) = open_test();
        // Verify query plan uses idx_log_chunks_seq without TEMP B-TREE.
        for run in 0..3 {
            let chunks: Vec<Chunk> = (0..200)
                .map(|i| make_chunk(i + 1, (i * 10 + 1) as u64, (i * 10 + 10) as u64, b"x"))
                .collect();
            ldb.put_chunks(&format!("plan-{run}"), "job", "job", &chunks, None)
                .unwrap();
        }
        ldb.db
            .with_conn(|conn| -> Result<(), LogDbError> {
                conn.execute_batch("ANALYZE;")?;
                Ok(())
            })
            .unwrap();
        let plan: String = ldb
            .rdb
            .with_conn(|conn| -> Result<String, LogDbError> {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {EACH_CHUNK_QUERY}"))?;
                let mut rows = stmt.query(params!["plan-1", 1000_i64])?;
                let mut parts = Vec::new();
                while let Some(row) = rows.next()? {
                    let detail: String = row.get(3)?;
                    parts.push(detail);
                }
                Ok(parts.join("; "))
            })
            .unwrap();
        assert!(
            plan.contains("idx_log_chunks_seq") && !plan.contains("TEMP B-TREE"),
            "unexpected plan: {plan}"
        );

        // Chunks 3..=7 with gaps and neighbor run.
        let chunks: Vec<Chunk> = (3..=7)
            .map(|n| make_chunk(n, (n * 10) as u64, (n * 10 + 5) as u64, &[n as u8]))
            .collect();
        ldb.put_chunks("run", "job", "job", &chunks, None).unwrap();
        ldb.put_chunks("other", "job", "job", &[make_chunk(1, 1, 1000, b"o")], None)
            .unwrap();

        for after in 0_u64..=80 {
            let want: Vec<i32> = chunks
                .iter()
                .filter(|c| c.last > after)
                .map(|c| c.number)
                .collect();
            let mut got = Vec::new();
            ldb.each_chunk::<LogDbError, _>("run", after, None, |c| {
                got.push(c.number);
                Ok(true)
            })
            .unwrap();
            assert_eq!(got, want, "after={after}");
        }

        // Early stop returns Ok(()).
        let mut count = 0;
        ldb.each_chunk::<LogDbError, _>("run", 0, None, |_| {
            count += 1;
            Ok(false)
        })
        .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn file_chunk_rows_accounting_and_deletions() {
        let (dir, ldb) = open_test();
        let old = Utc::now() - ChronoDuration::hours(48);
        let recent = Utc::now();

        put_file_chunk(&ldb, "big", 1, 5000, recent);
        ldb.put_chunks_at("big", "job", "job", recent, &[make_chunk(2, 2, 2, b"tail")], None)
            .unwrap();

        let mut got = Vec::new();
        ldb.each_chunk::<LogDbError, _>("big", 0, None, |c| {
            got.push(c);
            Ok(true)
        })
        .unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].file_bytes, 5000);
        assert!(got[0].blob.is_empty());
        assert_eq!(got[1].file_bytes, 0);
        assert_eq!(got[1].blob, b"tail");

        let files = ldb.file_chunks("big").unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains(&1));
        assert_eq!(ldb.stats().unwrap().blob_bytes, 5004);
        assert_eq!(ldb.chunk_file_bytes(), 5000);

        // Invalid run IDs must be rejected without touching files.
        let sentinel = dir.path().join("sentinel.txt");
        fs::write(&sentinel, b"keep").unwrap();
        for bad in ["", ".", "..", "a/b", r"a\b", "a.b"] {
            assert!(matches!(
                ldb.delete_runs(&[bad], None),
                Err(LogDbError::InvalidRunId(_))
            ));
            assert!(ldb.chunk_path("big", 1).exists());
            assert!(sentinel.exists());
        }

        // Prune by age deletes only expired file and removes empty run dir.
        put_file_chunk(&ldb, "old", 1, 100, old);
        let pruned = ldb.prune(Utc::now() - ChronoDuration::hours(1), None).unwrap();
        assert_eq!(pruned.chunks, 1);
        assert_eq!(pruned.bytes, 100);
        assert_eq!(pruned.runs, 1);
        assert!(!ldb.run_files_dir("old").exists());
        assert!(ldb.chunk_path("big", 1).exists());

        // Delete run removes its archive dir.
        ldb.delete_run("big", None).unwrap();
        assert!(!ldb.run_files_dir("big").exists());
        assert_eq!(ldb.chunk_file_bytes(), 0);
    }

    #[test]
    fn prune_in_batches_and_prune_to_size_with_files() {
        let (_dir, ldb) = open_test();
        let old = Utc::now() - ChronoDuration::hours(48);
        for r in 0..3 {
            put_run(&ldb, &format!("old-{r}"), old, PRUNE_BATCH, 16);
        }
        put_run(&ldb, "fresh", Utc::now(), 2, 16);
        let res = ldb
            .prune(Utc::now() - ChronoDuration::hours(24), None)
            .unwrap();
        assert_eq!(res.runs, 3);
        assert_eq!(res.chunks, (3 * PRUNE_BATCH) as i64);
        let st = ldb.stats().unwrap();
        assert_eq!(st.runs, 1);
        assert_eq!(st.chunks, 2);

        // Prune to size counts both SQLite pages and external file chunks.
        put_file_chunk(&ldb, "f-old", 1, 1 << 20, old);
        put_file_chunk(&ldb, "f-new", 1, 1 << 20, Utc::now());
        let used = ldb.used_bytes().unwrap();
        let budget = used + (1 << 20) + (1 << 19);
        let sized = ldb.prune_to_size(budget, None).unwrap();
        assert!(sized.chunks >= 1);
        assert!(!ldb.chunk_path("f-old", 1).exists());
        assert!(ldb.chunk_path("f-new", 1).exists());
    }

    #[test]
    fn prune_oldest_respects_protect_and_scans_past_many_protected() {
        let (_dir, ldb) = open_test();
        let base = Utc::now();
        put_run(&ldb, "c-newest", base, 2, 1000);
        put_run(&ldb, "a-oldest", base - ChronoDuration::hours(3), 2, 1000);
        put_run(&ldb, "b-middle", base - ChronoDuration::hours(1), 2, 1000);

        let res = prune_oldest_ok(&ldb, 2500, |_, _| false);
        assert_eq!(
            res,
            PruneResult {
                chunks: 3,
                bytes: 3000,
                runs: 1,
            }
        );
        assert_eq!(run_ids(&ldb), vec!["b-middle", "c-newest"]);

        // Many protected chunks (> PRUNE_BATCH) before eligible chunks must not stall.
        let (_dir2, ldb2) = open_test();
        let old = Utc::now() - ChronoDuration::hours(100);
        put_run(&ldb2, "protected", old, 3 * PRUNE_BATCH, 10);
        put_run(&ldb2, "eligible", old + ChronoDuration::hours(1), 4, 10);
        let res2 = prune_oldest_ok(&ldb2, 1 << 20, |id, _| id == "protected");
        assert_eq!(res2.chunks, 4);
        assert_eq!(res2.runs, 1);
        assert_eq!(ldb2.stats().unwrap().chunks, (3 * PRUNE_BATCH) as i64);
    }

    #[test]
    fn tail_start_keeps_newest_bytes_and_always_newest_chunk() {
        let (_dir, ldb) = open_test();
        put_run(&ldb, "run", Utc::now(), 5, 1000);
        for (keep, want) in [
            (1_i64, 5_i32),
            (1000, 5),
            (1001, 4),
            (2500, 3),
            (1 << 30, 1),
        ] {
            let (got, ok) = ldb.tail_start("run", keep, None).unwrap();
            assert!(ok);
            assert_eq!(got, want, "keep={keep}");
        }
        let (_, ok) = ldb.tail_start("missing", 1000, None).unwrap();
        assert!(!ok);
    }

    fn prune_oldest_ok(
        ldb: &LogDb,
        want: i64,
        protect: impl Fn(&str, i32) -> bool,
    ) -> PruneResult {
        let (res, err) = ldb.prune_oldest(want, protect, None);
        assert!(err.is_none(), "err={err:?}");
        res
    }

    /// Batches commit one by one, so a later failure must not hide what is
    /// already gone: the caller compacts and accounts for it.
    #[test]
    fn prune_oldest_reports_committed_batches_with_the_error() {
        let (dir, ldb) = open_test();
        let base = Utc::now();
        let old = PRUNE_BATCH + 10;
        put_run(&ldb, "old", base - ChronoDuration::hours(2), old, 100);
        put_run(&ldb, "poison", base, 1, 100);
        Connection::open(dir.path().join("minicrond-logs.db"))
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_delete BEFORE DELETE ON log_chunks
                 WHEN OLD.run_id='poison' BEGIN SELECT RAISE(ABORT,'disk I/O error'); END",
            )
            .unwrap();

        let (res, err) = ldb.prune_oldest(1 << 30, |_, _| false, None);
        assert!(err.is_some_and(|e| e.to_string().contains("disk I/O error")));
        assert_eq!(res.chunks, PRUNE_BATCH as i64);
        assert_eq!(res.bytes, PRUNE_BATCH as i64 * 100);
    }

    /// Each step is a transaction with its own fsync, so a step has to free its
    /// whole share of pages and not a single one.
    #[test]
    fn vacuum_step_frees_all_its_pages() {
        let (_dir, ldb) = open_test();
        let data = vec![7u8; 64 << 10];
        let chunks: Vec<Chunk> = (1..=16).map(|c| make_chunk(c, c as u64, c as u64, &data)).collect();
        let old = Utc::now() - ChronoDuration::hours(48);
        ldb.put_chunks_at("r", "job", "job", old, &chunks, None).unwrap();
        ldb.prune(Utc::now(), None).unwrap();
        let free = pragma_i64(&ldb, "freelist_count");
        assert!((100..1024).contains(&free), "free={free}");
        let more = ldb.write_conn(None, |conn| vacuum_step(conn)).unwrap();
        assert!(!more, "one step left {} free pages", pragma_i64(&ldb, "freelist_count"));
    }

    #[test]
    fn compact_releases_freed_pages_and_truncates_wal() {
        let (dir, ldb) = open_test();
        let old = Utc::now() - ChronoDuration::hours(48);
        for r in 0..8 {
            let chunks: Vec<Chunk> = (1..=4)
                .map(|c| {
                    let data: Vec<u8> = (0..(64 << 10))
                        .map(|i| ((i * 73 + r * 17 + c as usize * 13) & 0xff) as u8)
                        .collect();
                    make_chunk(c, c as u64, c as u64, &data)
                })
                .collect();
            ldb.put_chunks_at(&format!("run-{r}"), "job", "job", old, &chunks, None)
                .unwrap();
        }
        ldb.prune(Utc::now(), None).unwrap();
        let before = pragma_i64(&ldb, "page_count");
        ldb.compact(None).unwrap();
        assert_eq!(pragma_i64(&ldb, "freelist_count"), 0);
        let after = pragma_i64(&ldb, "page_count");
        assert!(
            after * 4 <= before,
            "page count did not shrink enough: {before} -> {after}"
        );
        let (db_size, wal_size) = ldb.file_bytes().unwrap();
        assert!(db_size > 0);
        assert_eq!(wal_size, 0, "WAL should be truncated after compact");
        assert!(dir.path().join("minicrond-logs.db").exists());
    }

    #[test]
    fn sliced_busy_wait_respects_cancellation_and_restores_busy_timeout() {
        let (dir, ldb) = open_test();
        put_run(&ldb, "existing", Utc::now(), 2, 16 << 10);
        ldb.delete_run("existing", None).unwrap(); // leave free pages for compact

        // Hold an external IMMEDIATE write lock on the database.
        let holder = Connection::open(dir.path().join("minicrond-logs.db")).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE;").unwrap();

        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        let timer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(250));
            cancel_trigger.cancel();
        });

        let start = Instant::now();
        let err = ldb
            .put_chunks("blocked", "job", "job", &[make_chunk(1, 1, 1, b"x")], Some(&cancel))
            .unwrap_err();
        let took = start.elapsed();
        timer.join().unwrap();

        assert!(err.is_canceled(), "expected Canceled, got {err}");
        assert!(
            took < Duration::from_secs(2),
            "waited too long after cancel: {took:?}"
        );

        // Pre-canceled maintenance operations return Canceled immediately.
        assert!(ldb.prune(Utc::now(), Some(&cancel)).unwrap_err().is_canceled());
        assert!(ldb.prune_to_size(1, Some(&cancel)).unwrap_err().is_canceled());
        assert!(ldb.compact(Some(&cancel)).unwrap_err().is_canceled());
        assert!(ldb
            .prune_oldest(100, |_, _| false, Some(&cancel))
                    .1
                    .unwrap()
            .is_canceled());

        // Release external lock: normal writes succeed and busy_timeout is back to 5000.
        holder.execute_batch("ROLLBACK;").unwrap();
        drop(holder);
        assert_eq!(pragma_i64(&ldb, "busy_timeout"), 5000);
        ldb.put_chunks("after", "job", "job", &[make_chunk(1, 1, 1, b"y")], None)
            .unwrap();
    }

    #[test]
    fn failed_busy_timeout_restore_discards_writer_connection() {
        let (_dir, ldb) = open_test();
        ldb.fail_restore_busy_timeout.store(true, Ordering::SeqCst);
        ldb.put_chunks("run", "job", "job", &[make_chunk(1, 1, 1, b"x")], None)
            .unwrap();
        ldb.fail_restore_busy_timeout.store(false, Ordering::SeqCst);

        // Replacement connection must have default 5000ms busy_timeout, not 100ms.
        assert_eq!(pragma_i64(&ldb, "busy_timeout"), 5000);
        assert_eq!(pragma_i64(&ldb, "foreign_keys"), 1);
    }

    #[test]
    fn delete_runs_and_put_chunks_rollback_on_failure() {
        let (_dir, ldb) = open_test();
        for id in ["first", "blocked", "last"] {
            ldb.put_chunks(id, "job", "job", &[make_chunk(1, 1, 1, b"blob")], None)
                .unwrap();
        }
        ldb.db
            .with_conn(|conn| -> Result<(), LogDbError> {
                conn.execute_batch(
                    "CREATE TRIGGER block_delete BEFORE DELETE ON log_runs WHEN OLD.run_id='blocked' BEGIN SELECT RAISE(ABORT, 'injected'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        assert!(ldb
            .delete_runs(&["first", "blocked", "last"], None)
            .is_err());
        let st = ldb.stats().unwrap();
        assert_eq!(st.runs, 3);
        assert_eq!(st.chunks, 3);

        ldb.db
            .with_conn(|conn| -> Result<(), LogDbError> {
                conn.execute_batch("DROP TRIGGER block_delete;")?;
                Ok(())
            })
            .unwrap();
        ldb.delete_runs(&["first", "blocked", "last"], None)
            .unwrap();
        let st = ldb.stats().unwrap();
        assert_eq!(st.runs, 0);
        assert_eq!(st.chunks, 0);

        // put_chunks also rolls back completely on failure.
        ldb.put_chunks("keep", "original", "job", &[make_chunk(1, 1, 1, b"original")], None)
            .unwrap();
        ldb.db
            .with_conn(|conn| -> Result<(), LogDbError> {
                conn.execute_batch(
                    "CREATE TRIGGER block_chunk BEFORE INSERT ON log_chunks WHEN NEW.number=2 BEGIN SELECT RAISE(ABORT, 'injected'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        assert!(ldb
            .put_chunks(
                "keep",
                "changed",
                "worker",
                &[make_chunk(1, 1, 1, b"changed"), make_chunk(2, 2, 2, b"new")],
                None,
            )
            .is_err());
        let job: String = ldb
            .rdb
            .with_conn(|conn| -> Result<String, LogDbError> {
                Ok(conn.query_row(
                    "SELECT job FROM log_runs WHERE run_id='keep'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(job, "original");
        let mut blobs = Vec::new();
        ldb.each_chunk::<LogDbError, _>("keep", 0, None, |c| {
            blobs.push(c.blob);
            Ok(true)
        })
        .unwrap();
        assert_eq!(blobs, vec![b"original".to_vec()]);
    }

    #[test]
    fn each_chunk_releases_reader_before_callback_and_paginates() {
        let (_dir, ldb) = open_test();
        let total = 500_i32;
        let chunks: Vec<Chunk> = (1..=total)
            .map(|n| make_chunk(n, n as u64, n as u64, b"x"))
            .collect();
        ldb.put_chunks("run", "job", "job", &chunks, None).unwrap();

        let mut seen = Vec::new();
        let mut after = 0_u64;
        loop {
            let mut page = 0;
            ldb.each_chunk::<LogDbError, _>("run", after, None, |c| {
                // Reader connection must already be released back to the pool before callback runs.
                assert_eq!(ldb.pool_stats().1.in_use, 0);
                seen.push(c.number);
                after = c.last;
                page += 1;
                Ok(page < 7)
            })
            .unwrap();
            if page == 0 {
                break;
            }
        }
        assert_eq!(seen, (1..=total).collect::<Vec<_>>());
    }

    #[test]
    fn file_bytes_counts_wal_and_reopen_drops_legacy_index() {
        let (dir, ldb) = open_test();
        let (db0, _) = ldb.file_bytes().unwrap();
        assert!(db0 > 0);

        ldb.db
            .with_conn(|conn| -> Result<(), LogDbError> {
                conn.execute_batch("PRAGMA wal_autocheckpoint = 0;")?;
                conn.execute_batch(
                    "CREATE INDEX IF NOT EXISTS idx_log_runs_time ON log_runs(created_us);",
                )?;
                Ok(())
            })
            .unwrap();
        for i in 0..20 {
            put_run(&ldb, &format!("run-{i}"), Utc::now(), 1, 32 << 10);
        }
        let (db, wal) = ldb.file_bytes().unwrap();
        assert!(db > 0);
        assert!(wal >= 20 * (32 << 10), "expected WAL >= 640 KiB, got {wal}");

        ldb.close();
        let (w_stats, r_stats) = ldb.pool_stats();
        assert_eq!(w_stats.open, 0);
        assert_eq!(r_stats.open, 0);

        // Reopen drops legacy idx_log_runs_time.
        let reopened = LogDb::open(dir.path(), sqlite::Options::default()).unwrap();
        let has_legacy: i64 = reopened
            .rdb
            .with_conn(|conn| -> Result<i64, LogDbError> {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE type='index' AND name='idx_log_runs_time'",
                    [],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(has_legacy, 0);
    }

    #[test]
    fn maintenance_ops_abort_while_waiting_on_external_lock() {
        let (dir, ldb) = open_test();
        let old = Utc::now() - ChronoDuration::hours(2);
        put_run(&ldb, "a", old, 2, 64 << 10);
        put_run(&ldb, "gone", old, 1, 256 << 10);
        ldb.delete_run("gone", None).unwrap(); // leaves free pages for compact

        let holder = Connection::open(dir.path().join("minicrond-logs.db")).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE;").unwrap();

        for name in ["delete_runs", "prune", "prune_to_size", "prune_oldest", "compact"] {
            let cancel = CancellationToken::new();
            let trigger = cancel.clone();
            let t = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(220));
                trigger.cancel();
            });
            let start = Instant::now();
            let err = match name {
                "delete_runs" => ldb.delete_runs(&["a"], Some(&cancel)).unwrap_err(),
                "prune" => ldb
                    .prune(Utc::now() + ChronoDuration::hours(1), Some(&cancel))
                    .unwrap_err(),
                "prune_to_size" => ldb.prune_to_size(1, Some(&cancel)).unwrap_err(),
                "prune_oldest" => ldb
                    .prune_oldest(1024, |_, _| false, Some(&cancel))
                    .1
                    .unwrap(),
                "compact" => ldb.compact(Some(&cancel)).unwrap_err(),
                _ => unreachable!(),
            };
            let took = start.elapsed();
            t.join().unwrap();
            assert!(err.is_canceled(), "{name}: expected Canceled, got {err}");
            assert!(
                took < Duration::from_secs(2),
                "{name}: waited {took:?} after cancel"
            );
        }

        holder.execute_batch("ROLLBACK;").unwrap();
    }

    #[test]
    fn delete_runs_handles_more_than_128_runs_and_prune_oldest_empty_and_files() {
        let (_dir, ldb) = open_test();
        assert_eq!(
            prune_oldest_ok(&ldb, 1000, |_, _| false),
            PruneResult::default()
        );

        let now = Utc::now();
        let ids: Vec<String> = (0..150).map(|i| format!("r-{i:03}")).collect();
        for id in &ids {
            ldb.put_chunks_at(id, "job", "job", now, &[make_chunk(1, 1, 1, b"x")], None)
                .unwrap();
        }
        ldb.delete_runs(&ids, None).unwrap();
        assert_eq!(ldb.stats().unwrap().runs, 0);

        // prune_oldest deletes external file chunks and cleans up files.
        let old = now - ChronoDuration::hours(24);
        put_file_chunk(&ldb, "f-old", 1, 4000, old);
        put_file_chunk(&ldb, "f-new", 1, 4000, now);
        let res = prune_oldest_ok(&ldb, 3000, |_, _| false);
        assert_eq!(
            res,
            PruneResult {
                chunks: 1,
                bytes: 4000,
                runs: 1,
            }
        );
        assert!(!ldb.chunk_path("f-old", 1).exists());
        assert!(ldb.chunk_path("f-new", 1).exists());
    }
}
