// Package logdb owns the long-term log archive: a SQLite database kept in its
// own file (minicrond-logs.db, separate from the main minicrond.db). The file
// based logstore buffer copies sealed chunks here so logs survive daemon
// restarts in one queryable place while the live buffer stays small.
package logdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/khanhicetea/minicrond/internal/sqlite"
)

const SchemaVersion = 1

// Chunk is one sealed, compressed stream of log frames as produced by the
// logstore file writer. Blobs are stored verbatim so archived chunks decode
// with the exact same framing as the on-disk buffer.
//
// A large chunk is archived as a file instead (ADR-20): its row keeps the
// sequence range and FileBytes > 0, Blob is empty, and the compressed stream
// lives at ChunkPath(run, number). Small chunks stay blobs, where SQLite packs
// them far tighter than one filesystem block per file.
type Chunk struct {
	Number    int    // chunk sequence within the run
	First     uint64 // first frame sequence in the blob
	Last      uint64 // last frame sequence in the blob
	RawBytes  int64  // uncompressed frame bytes (accounting only)
	Blob      []byte // compressed frame stream; empty for a file chunk
	FileBytes int64  // size of the archive file; 0 for a blob chunk
}

// RunChunks is one run's share of a multi-run archive transaction.
type RunChunks struct {
	RunID, Job, Kind string
	Chunks           []Chunk
}

// LogDB is the archive. db is the single writer connection; rdb is a
// read-only pool so log pages and downloads never queue behind archival or
// pruning, and vice versa.
type LogDB struct {
	db, rdb *sql.DB
	path    string // the database file, for on-disk size accounting
	files   string // directory of file chunks: <files>/<run_id>/<number>.zst
	// stmts holds the archive upserts, prepared at Open so transactions on
	// the single writer connection can reuse them (see putChunks).
	stmts *sqlite.StmtCache
}

// FilesDirName is the directory next to minicrond-logs.db that holds archived
// file chunks.
const FilesDirName = "log-archive"

// Open creates or opens <dataDir>/minicrond-logs.db.
func Open(dataDir string, opt ...sqlite.Options) (*LogDB, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create log database directory: %w", err)
	}
	path := filepath.Join(dataDir, "minicrond-logs.db")
	db, err := sqlite.Open(path, opt...)
	if err != nil {
		return nil, fmt.Errorf("open log database: %w", err)
	}
	l := &LogDB{db: db, path: path, files: filepath.Join(dataDir, FilesDirName), stmts: sqlite.NewStmtCache(db)}
	if err := l.initSchema(context.Background()); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare log database: %w", err), db.Close())
	}
	// A failed prepare is not fatal: putChunks then parses the SQL each time.
	for _, q := range []string{putRunSQL, putChunkSQL} {
		_, _ = l.stmts.Prepare(context.Background(), q)
	}
	if l.rdb, err = sqlite.OpenReader(path); err != nil {
		return nil, errors.Join(fmt.Errorf("open log database read pool: %w", err), db.Close())
	}
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		if err := os.Chmod(p, 0o600); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(fmt.Errorf("set log database permissions: %w", err), l.Close())
		}
	}
	return l, nil
}

func (l *LogDB) Close() error { return errors.Join(l.stmts.Close(), l.rdb.Close(), l.db.Close()) }

// FilesDir is the directory that holds archived file chunks.
func (l *LogDB) FilesDir() string { return l.files }

// RunFilesDir is the directory of one run's archived file chunks.
func (l *LogDB) RunFilesDir(runID string) string { return filepath.Join(l.files, runID) }

// ChunkPath is where an archived file chunk lives.
func (l *LogDB) ChunkPath(runID string, number int) string {
	return filepath.Join(l.files, runID, fmt.Sprintf("%06d.zst", number))
}

// removeFiles unlinks the archive files of deleted file-chunk rows after their
// transaction committed, and then the run directories they leave empty. A
// crash in between leaves unreferenced files; SweepFiles removes them.
// Failures are logged: the rows are gone, so nothing can read the files.
func (l *LogDB) removeFiles(gone []fileRef) {
	dirs := make(map[string]bool)
	for _, f := range gone {
		if err := os.Remove(l.ChunkPath(f.run, f.number)); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Error("removing an archived log file failed; the next start removes it", "run", f.run, "chunk", f.number, "error", err)
		}
		dirs[f.run] = true
	}
	for run := range dirs {
		_ = os.Remove(l.RunFilesDir(run)) // fails harmlessly while chunks remain
	}
}

type fileRef struct {
	run    string
	number int
}

// scanDeleted collects the file chunks among rows returned by a DELETE ...
// RETURNING run_id, number, file_bytes, and the distinct runs they belonged to.
func scanDeleted(rows *sql.Rows) (n int64, files []fileRef, runs []any, err error) {
	seen := make(map[string]struct{})
	for rows.Next() {
		var f fileRef
		var size int64
		if err := rows.Scan(&f.run, &f.number, &size); err != nil {
			rows.Close()
			return n, files, runs, err
		}
		n++
		if size > 0 {
			files = append(files, f)
		}
		if _, ok := seen[f.run]; !ok {
			seen[f.run] = struct{}{}
			runs = append(runs, f.run)
		}
	}
	return n, files, runs, errors.Join(rows.Err(), rows.Close())
}

// deleteEmptied removes those of runs (the runs a chunk delete just touched)
// that have no chunk left, in the same transaction, and returns how many. It
// looks up each run by key: scanning log_runs instead held the writer for
// 0.25 s at 600,000 archived runs and 1.4 s at 3,000,000 (measured 2026-12-07).
func deleteEmptied(ctx context.Context, tx *sql.Tx, runs []any) (int64, error) {
	if len(runs) == 0 {
		return 0, nil
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM log_runs WHERE run_id IN ("+placeholders(len(runs))+") AND NOT EXISTS (SELECT 1 FROM log_chunks WHERE log_chunks.run_id=log_runs.run_id)", runs...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// PoolStats reports connection waits for the writer and the read pool.
func (l *LogDB) PoolStats() (writer, reader sql.DBStats) { return l.db.Stats(), l.rdb.Stats() }

func (l *LogDB) Ping(ctx context.Context) error { return l.db.PingContext(ctx) }

func (l *LogDB) initSchema(ctx context.Context) error {
	// Incremental auto-vacuum must be chosen before the file has a header,
	// which switching to WAL writes. On an existing file it is a no-op.
	if _, err := l.db.ExecContext(ctx, "PRAGMA auto_vacuum=INCREMENTAL"); err != nil {
		return err
	}
	if _, err := l.db.ExecContext(ctx, "PRAGMA journal_mode=WAL"); err != nil {
		return err
	}
	if err := sqlite.EnsureSchema(ctx, l.db, "log", ApplicationID, SchemaVersion, schema); err != nil {
		return err
	}
	// idx_log_runs_time was created by earlier builds and is used by no query;
	// every archived run maintained it. Best effort, retried at the next start.
	if _, err := l.db.ExecContext(ctx, "DROP INDEX IF EXISTS idx_log_runs_time"); err != nil {
		slog.Warn("dropping an unused log database index failed; it is retried at the next start", "error", err)
	}
	return nil
}

// ApplicationID is stored in the SQLite header of minicrond-logs.db ("MCRL").
const ApplicationID = 0x4d43524c

// A file chunk (ADR-20) has file_bytes > 0 and an empty blob. The partial
// index keeps the file byte total and per-run file lookups proportional to
// file chunks only.
const schema = `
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
CREATE INDEX idx_log_chunks_files ON log_chunks(run_id, number, file_bytes) WHERE file_bytes>0;`

// PutChunks upserts chunks for a run. Re-archiving the same chunk after a
// crash between the database write and the buffer-file cleanup is safe: the
// row is replaced, never duplicated. Retries preserve its original archive
// time and do not erase run metadata unavailable during orphan recovery.
func (l *LogDB) PutChunks(ctx context.Context, runID, job, kind string, at time.Time, chunks []Chunk) error {
	if len(chunks) == 0 {
		return nil
	}
	now := at.UnixMicro()
	return l.writeTx(ctx, func(tx *sql.Tx) error {
		runStmt, err := l.txStmt(ctx, tx, putRunSQL)
		if err != nil {
			return err
		}
		defer runStmt.Close()
		chunkStmt, err := l.txStmt(ctx, tx, putChunkSQL)
		if err != nil {
			return err
		}
		defer chunkStmt.Close()
		return putChunksWith(ctx, runStmt, chunkStmt, runID, job, kind, now, chunks)
	})
}

// PutRuns archives several runs in one transaction, so a burst of short runs
// costs one commit (and one WAL fsync) instead of one per run (ADR-20).
func (l *LogDB) PutRuns(ctx context.Context, at time.Time, runs []RunChunks) error {
	if !slices.ContainsFunc(runs, func(r RunChunks) bool { return len(r.Chunks) > 0 }) {
		return nil
	}
	now := at.UnixMicro()
	return l.writeTx(ctx, func(tx *sql.Tx) error {
		runStmt, err := l.txStmt(ctx, tx, putRunSQL)
		if err != nil {
			return err
		}
		defer runStmt.Close()
		chunkStmt, err := l.txStmt(ctx, tx, putChunkSQL)
		if err != nil {
			return err
		}
		defer chunkStmt.Close()
		for _, r := range runs {
			if len(r.Chunks) == 0 {
				continue
			}
			if err := putChunksWith(ctx, runStmt, chunkStmt, r.RunID, r.Job, r.Kind, now, r.Chunks); err != nil {
				return err
			}
		}
		return nil
	})
}

const (
	putRunSQL = `INSERT INTO log_runs(run_id,job,kind,created_us,updated_us) VALUES(?,?,?,?,?)
		ON CONFLICT(run_id) DO UPDATE SET job=COALESCE(NULLIF(excluded.job,''),log_runs.job),
		kind=COALESCE(NULLIF(excluded.kind,''),log_runs.kind), updated_us=excluded.updated_us`
	putChunkSQL = `INSERT INTO log_chunks(run_id,number,first_seq,last_seq,raw_bytes,archived_us,blob,file_bytes) VALUES(?,?,?,?,?,?,?,?)
		ON CONFLICT(run_id,number) DO UPDATE SET first_seq=excluded.first_seq,last_seq=excluded.last_seq,raw_bytes=excluded.raw_bytes,blob=excluded.blob,file_bytes=excluded.file_bytes`
)

// txStmt binds a statement prepared at Open to tx, so the SQL is parsed once
// per connection rather than once per run; database/sql prepares it once on a
// replacement connection. Without a cached statement it prepares query in tx.
func (l *LogDB) txStmt(ctx context.Context, tx *sql.Tx, query string) (*sql.Stmt, error) {
	if stmt := l.stmts.Lookup(query); stmt != nil {
		return tx.StmtContext(ctx, stmt), nil
	}
	return tx.PrepareContext(ctx, query)
}

func putChunksWith(ctx context.Context, runStmt, chunkStmt *sql.Stmt, runID, job, kind string, now int64, chunks []Chunk) error {
	if _, err := runStmt.ExecContext(ctx, runID, job, kind, now, now); err != nil {
		return err
	}
	for _, c := range chunks {
		if _, err := chunkStmt.ExecContext(ctx, runID, c.Number, c.First, c.Last, c.RawBytes, now, blobArg(c), c.FileBytes); err != nil {
			return err
		}
	}
	return nil
}

// blobArg keeps the NOT NULL blob column satisfied for file chunks.
func blobArg(c Chunk) []byte {
	if c.Blob == nil {
		return []byte{}
	}
	return c.Blob
}

// Archive and deletion transactions wait for the SQLite write lock in short
// slices and retry, instead of one long busy wait: SQLite's own busy handler
// ignores context cancellation, so a stuck lock holder would otherwise keep a
// shutting-down caller (and the database it must close) busy for the whole
// busy_timeout. The overall wait stays the connection's usual five seconds.
const (
	busySlice = 100 * time.Millisecond
	busyTotal = 5 * time.Second
)

// writeTx runs fn in a transaction on the writer connection, retrying the
// whole transaction while SQLite reports the database busy, and giving up as
// soon as ctx ends.
func (l *LogDB) writeTx(ctx context.Context, fn func(*sql.Tx) error) error {
	return l.writeConn(ctx, func(conn *sql.Conn) error { return runTx(ctx, conn, fn) })
}

// writeConn runs fn on the writer connection with the sliced busy wait, retrying
// it as a whole while SQLite reports the database busy. fn must be safe to
// repeat. Every statement that can wait for the write lock (archive, delete,
// prune, vacuum, checkpoint) goes through here so shutdown can interrupt it.
func (l *LogDB) writeConn(ctx context.Context, fn func(*sql.Conn) error) error {
	conn, err := l.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout=%d", busySlice.Milliseconds())); err != nil {
		return err
	}
	defer func() {
		if err := restoreBusyTimeout(context.WithoutCancel(ctx), conn); err != nil {
			// The pool has a single writer connection: leaving the short wait on
			// it would make every later writer fail with SQLITE_BUSY. Discard the
			// connection; a new one starts with the full busy_timeout.
			slog.Error("restoring the log database busy timeout failed; discarding the connection", "error", err)
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	start := time.Now()
	for {
		// The writer connection starts transactions with BEGIN IMMEDIATE, so
		// the busy wait usually happens in BeginTx itself.
		err := fn(conn)
		if err == nil || !isBusy(err) || time.Since(start) >= busyTotal {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("%w: %w", ctxErr, err)
		}
	}
}

func runTx(ctx context.Context, conn *sql.Conn, fn func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err = fn(tx); err == nil {
		err = tx.Commit()
	}
	if err != nil {
		tx.Rollback()
	}
	return err
}

// restoreBusyTimeout returns the writer connection to its normal wait. It is a
// variable so tests can inject a failure.
var restoreBusyTimeout = func(ctx context.Context, conn *sql.Conn) error {
	_, err := conn.ExecContext(ctx, "PRAGMA busy_timeout=5000")
	return err
}

func isBusy(err error) bool {
	return strings.Contains(err.Error(), "SQLITE_BUSY") || strings.Contains(err.Error(), "database is locked")
}

// eachChunkQuery selects the next chunk of a run after a frame sequence. It is
// sequence-oriented on purpose (A06): idx_log_chunks_seq(run_id,last_seq)
// answers both the range condition and the ordering, so SQLite seeks straight
// to the first chunk beyond the cursor and stops. The former form filtered
// last_seq while walking the (run_id,number) index from the first chunk, which
// revisited every consumed chunk on each call. Chunk numbers and last sequences
// grow together within a run (sequences are assigned in write order and chunks
// are numbered in write order), so sequence order is chunk-number order.
const eachChunkQuery = "SELECT number,first_seq,last_seq,raw_bytes,blob,file_bytes FROM log_chunks WHERE run_id=? AND last_seq>? ORDER BY last_seq LIMIT 1"

// EachChunk iterates archived chunks of a run in order. Chunks whose last
// frame is at or below after are skipped. Returning false from fn stops the
// iteration; the callback error (if any) is returned wrapped. Each step is an
// index seek on the frame sequence, so the cost of a call depends on the chunks
// it returns and not on how many chunks precede after.
func (l *LogDB) EachChunk(ctx context.Context, runID string, after uint64, fn func(Chunk) (bool, error)) error {
	cursor := after
	for {
		// Fetch one blob at a time and release the connection before decoding.
		// A row-count batch alone could prefetch hundreds of MiB for a tiny page.
		var c Chunk
		err := l.rdb.QueryRowContext(ctx, eachChunkQuery, runID, cursor).
			Scan(&c.Number, &c.First, &c.Last, &c.RawBytes, &c.Blob, &c.FileBytes)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ok, err := fn(c)
		if err != nil {
			return fmt.Errorf("chunk %d of run %s: %w", c.Number, runID, err)
		}
		if !ok {
			return nil
		}
		cursor = max(cursor, c.Last)
	}
}

func validRunID(runID string) bool {
	return runID != "" && !strings.ContainsAny(runID, `./\`)
}

// DeleteRun removes a run and all of its archived chunks.
func (l *LogDB) DeleteRun(ctx context.Context, runID string) error {
	return l.DeleteRuns(ctx, []string{runID})
}

// DeleteRuns removes up to a page of archived runs in one transaction. Both
// tables are deleted explicitly so cleanup does not depend on connection-local
// foreign-key settings if the SQLite connection is ever recreated.
func (l *LogDB) DeleteRuns(ctx context.Context, runIDs []string) error {
	if len(runIDs) == 0 {
		return nil
	}
	for _, id := range runIDs {
		if !validRunID(id) {
			return fmt.Errorf("invalid run id %q", id)
		}
	}
	var fileRuns []string
	err := l.writeTx(ctx, func(tx *sql.Tx) error {
		fileRuns = nil
		hasFiles := make(map[string]bool)
		for start := 0; start < len(runIDs); start += 128 {
			page := runIDs[start:min(start+128, len(runIDs))]
			args := make([]any, len(page))
			for i, id := range page {
				args[i] = id
			}
			placeholders := strings.TrimSuffix(strings.Repeat("?,", len(page)), ",")
			rows, err := tx.QueryContext(ctx, "DELETE FROM log_chunks WHERE run_id IN ("+placeholders+") RETURNING run_id, file_bytes", args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id string
				var fileBytes int64
				if err := rows.Scan(&id, &fileBytes); err != nil {
					rows.Close()
					return err
				}
				if fileBytes > 0 && validRunID(id) && !hasFiles[id] {
					hasFiles[id] = true
					fileRuns = append(fileRuns, id)
				}
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM log_runs WHERE run_id IN ("+placeholders+")", args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, id := range fileRuns {
		if err := os.RemoveAll(l.RunFilesDir(id)); err != nil {
			slog.Error("removing archived log files failed; the next start removes them", "run", id, "error", err)
		}
	}
	return nil
}

// pruneBatch bounds each prune transaction. Chunks are up to about 1 MiB, so
// a batch stays short enough that archival and log reads interleave with it.
const pruneBatch = 256

// Prune applies a rolling age window to individual archived chunks. A run row
// is removed only after its final retained chunk is gone. Chunks are deleted
// in small transactions, so a large backlog never holds the writer for long.
func (l *LogDB) Prune(ctx context.Context, before time.Time) (int64, error) {
	_, runs, err := l.deleteChunks(ctx, "SELECT rowid FROM log_chunks WHERE archived_us<? LIMIT ?", before.UnixMicro())
	if err != nil {
		return runs, err
	}
	// Every chunk delete removes the runs it empties in its own transaction.
	// This scan of log_runs only mops up rows left by older builds; it runs
	// here, once a day, and not on the size and disk-pressure paths.
	swept, err := l.deleteEmptyRuns(ctx)
	return runs + swept, err
}

// PruneToSize removes the oldest archived chunks until the database's used
// pages plus the archived files fit in maxBytes. It returns the number of runs
// removed entirely.
func (l *LogDB) PruneToSize(ctx context.Context, maxBytes int64) (int64, error) {
	var runs int64
	for {
		used, err := l.usedBytes(ctx)
		if err != nil {
			return runs, err
		}
		files, err := l.fileBytes(ctx, l.db)
		if err != nil {
			return runs, err
		}
		used += files
		if used <= maxBytes {
			break
		}
		n, emptied, err := l.deleteOldest(ctx, used-maxBytes)
		runs += emptied
		if err != nil {
			return runs, err
		}
		if n == 0 {
			break // Only metadata is left; it cannot shrink further.
		}
	}
	return runs, nil
}

// deleteOldest deletes the oldest chunks whose blobs add up to at least
// excess bytes, at most one batch per call, in one transaction, together with
// the runs that leaves empty. It returns the chunks and runs removed.
func (l *LogDB) deleteOldest(ctx context.Context, excess int64) (deleted, runs int64, err error) {
	var gone []fileRef
	err = l.writeTx(ctx, func(tx *sql.Tx) error {
		deleted, runs, gone = 0, 0, nil
		rows, err := tx.QueryContext(ctx, "SELECT rowid, LENGTH(blob)+file_bytes FROM log_chunks ORDER BY archived_us, rowid LIMIT ?", pruneBatch)
		if err != nil {
			return err
		}
		var ids []any
		var freed int64
		for rows.Next() && freed < excess {
			var id, size int64
			if err := rows.Scan(&id, &size); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
			freed += size
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(ids) == 0 {
			return err
		}
		rows, err = tx.QueryContext(ctx, "DELETE FROM log_chunks WHERE rowid IN ("+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+") RETURNING run_id, number, file_bytes", ids...)
		if err != nil {
			return err
		}
		var touched []any
		if deleted, gone, touched, err = scanDeleted(rows); err != nil {
			return err
		}
		runs, err = deleteEmptied(ctx, tx, touched)
		return err
	})
	if err == nil {
		l.removeFiles(gone)
	}
	return deleted, runs, err
}

// Compact returns pages freed by pruning to the filesystem, a step at a time,
// and truncates the WAL that the deletions grew.
//
// The writer connection is released after every step. Holding it for the whole
// run made an archive commit wait for all of it (about 2.4 s per GiB freed,
// measured 2026-12-07), and a worker checkpoint waits for that commit holding
// the locks the worker's output capture needs.
func (l *LogDB) Compact(ctx context.Context) error {
	for more := true; more; {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := l.writeConn(ctx, func(conn *sql.Conn) error {
			more = false
			var free, after int64
			if err := conn.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&free); err != nil || free == 0 {
				return err
			}
			if _, err := conn.ExecContext(ctx, "PRAGMA incremental_vacuum(1024)"); err != nil {
				return err
			}
			if err := conn.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&after); err != nil {
				return err
			}
			// No progress means auto-vacuum is off for this file: nothing
			// can be released.
			more = after > 0 && after < free
			return nil
		})
		if err != nil {
			return err
		}
	}
	return l.writeConn(ctx, func(conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
		return err
	})
}

// deleteChunks deletes every chunk selected by a rowid query whose last
// parameter is the batch size, one batch per transaction. It returns the
// chunks deleted and the runs that left empty and removed.
func (l *LogDB) deleteChunks(ctx context.Context, selectRows string, args ...any) (chunks, runs int64, err error) {
	for {
		n, emptied, err := l.deleteChunkBatch(ctx, selectRows, args...)
		chunks += n
		runs += emptied
		if err != nil || n < pruneBatch {
			return chunks, runs, err
		}
	}
}

func (l *LogDB) deleteChunkBatch(ctx context.Context, selectRows string, args ...any) (n, runs int64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	var gone []fileRef
	err = l.writeTx(ctx, func(tx *sql.Tx) error {
		n, runs, gone = 0, 0, nil
		rows, err := tx.QueryContext(ctx, "DELETE FROM log_chunks WHERE rowid IN ("+selectRows+") RETURNING run_id, number, file_bytes", append(args, pruneBatch)...)
		if err != nil {
			return err
		}
		var touched []any
		if n, gone, touched, err = scanDeleted(rows); err != nil {
			return err
		}
		runs, err = deleteEmptied(ctx, tx, touched)
		return err
	})
	if err == nil {
		l.removeFiles(gone)
	}
	return n, runs, err
}

func (l *LogDB) deleteEmptyRuns(ctx context.Context) (int64, error) {
	var n int64
	err := l.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "DELETE FROM log_runs WHERE NOT EXISTS (SELECT 1 FROM log_chunks WHERE log_chunks.run_id=log_runs.run_id)")
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		return err
	})
	return n, err
}

// usedBytes is the size of the pages that hold data, excluding free pages.
func (l *LogDB) usedBytes(ctx context.Context) (int64, error) {
	var pages, free, size int64
	err := l.db.QueryRowContext(ctx, "SELECT p.page_count, f.freelist_count, s.page_size FROM pragma_page_count() p, pragma_freelist_count() f, pragma_page_size() s").Scan(&pages, &free, &size)
	return (pages - free) * size, err
}

// fileBytes totals the archived file chunks through their partial index.
func (l *LogDB) fileBytes(ctx context.Context, db *sql.DB) (int64, error) {
	var n int64
	err := db.QueryRowContext(ctx, "SELECT COALESCE(SUM(file_bytes),0) FROM log_chunks WHERE file_bytes>0").Scan(&n)
	return n, err
}

// FileChunks reports which chunk numbers of a run are archived as files.
func (l *LogDB) FileChunks(ctx context.Context, runID string) (map[int]bool, error) {
	rows, err := l.rdb.QueryContext(ctx, "SELECT number FROM log_chunks WHERE run_id=? AND file_bytes>0", runID)
	if err != nil {
		return nil, err
	}
	out := make(map[int]bool)
	for rows.Next() {
		var n int
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return nil, err
		}
		out[n] = true
	}
	return out, errors.Join(rows.Err(), rows.Close())
}

// Stats reports archive totals for logging and diagnostics. blobBytes counts
// archived file chunks too.
func (l *LogDB) Stats(ctx context.Context) (runs, chunks, blobBytes int64, err error) {
	// One snapshot and one chunk-table scan keep counts consistent with sizes.
	err = l.rdb.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM log_runs), COUNT(*), COALESCE(SUM(LENGTH(blob)+file_bytes),0)
		FROM log_chunks`).Scan(&runs, &chunks, &blobBytes)
	return runs, chunks, blobBytes, err
}
