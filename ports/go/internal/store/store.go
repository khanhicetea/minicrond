package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/khanhicetea/minicrond/internal/config"
	"github.com/khanhicetea/minicrond/internal/model"
	"github.com/khanhicetea/minicrond/internal/sqlite"
)

const SchemaVersion = 1

// Sentinel errors used by callers to map storage failures onto API statuses.
var ErrRevisionConflict = errors.New("revision conflict")
var ErrReadOnly = errors.New("config-owned definition is read-only")
var ErrIdempotencyConflict = errors.New("idempotency key reused with different request")
var ErrIdempotencyKeyExists = errors.New("active idempotency key already exists")

// ErrInvalidTransition reports a lifecycle update whose guard did not match:
// the run is missing or already in an incompatible state. Retrying cannot help.
var ErrInvalidTransition = errors.New("invalid state transition")

// Store owns the metadata database. db is the single writer connection; rdb
// is a small read-only pool for API listings and metrics, so a slow read can
// never hold up run transitions or schedule state.
type Store struct {
	db, rdb *sql.DB
	// readOnly: the data directory is not writable and both pools are the
	// same immutable connection pool (openReadOnly).
	readOnly bool
	// syncFull: the writer commits with synchronous=FULL, so writes that only
	// need to survive a daemon crash can be relaxed (relaxed.go).
	syncFull bool
	// stmts caches the per-run writes (run row, terminal transition).
	stmts *sqlite.StmtCache
	// history defers the fsync of run rows and terminal states (ADR-23, relaxed.go).
	history historySync
}

type RunMetrics struct {
	Total         int               `json:"total"`
	Succeeded     int               `json:"succeeded"`
	Failed        int               `json:"failed"`
	Active        int               `json:"active"`
	Queued        int               `json:"queued"`
	DurationP50MS *int64            `json:"duration_p50_ms,omitempty"`
	DurationP95MS *int64            `json:"duration_p95_ms,omitempty"`
	Jobs          []RunJobMetrics   `json:"jobs"`
	Buckets       []RunMetricBucket `json:"buckets"`
}

type RunJobMetrics struct {
	Name          string `json:"name"`
	Total         int    `json:"total"`
	Succeeded     int    `json:"succeeded"`
	Failed        int    `json:"failed"`
	Active        int    `json:"active"`
	DurationP50MS *int64 `json:"duration_p50_ms,omitempty"`
	DurationP95MS *int64 `json:"duration_p95_ms,omitempty"`
}

type RunMetricBucket struct {
	Success       int    `json:"success"`
	Failure       int    `json:"failure"`
	Active        int    `json:"active"`
	Queued        int    `json:"queued"`
	DurationP50MS *int64 `json:"duration_p50_ms,omitempty"`
	DurationP95MS *int64 `json:"duration_p95_ms,omitempty"`
}

func Open(ctx context.Context, dataDir string, opt ...sqlite.Options) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create metadata directory: %w", err)
	}
	if err := makePrivate(dataDir); err != nil {
		return nil, fmt.Errorf("set metadata directory permissions: %w", err)
	}
	path := filepath.Join(dataDir, "minicrond.db")
	db, err := sqlite.Open(path, opt...)
	if err != nil {
		return nil, fmt.Errorf("open metadata database: %w", err)
	}
	s := &Store{db: db, syncFull: sqlite.SyncFull(opt...), stmts: sqlite.NewStmtCache(db)}
	s.history = newHistorySync(s.syncFull, false)
	if err := s.initSchema(ctx); err != nil {
		if errors.Is(err, sqlite.ErrUnsupportedSchema) {
			return nil, errors.Join(fmt.Errorf("prepare metadata database: %w", err), db.Close())
		}
		// A read-only or full volume cannot open a WAL database for writing
		// (no -shm). Boot needs a readable database (ADR-16): fall back to a
		// read-only open when the schema is current, else report both errors.
		return openReadOnly(ctx, path, errors.Join(fmt.Errorf("prepare metadata database: %w", err), db.Close()))
	}
	if s.rdb, err = sqlite.OpenReader(path); err != nil {
		return nil, errors.Join(fmt.Errorf("open metadata read pool: %w", err), db.Close())
	}
	for _, dbPath := range []string{path, path + "-wal", path + "-shm"} {
		if err := makePrivate(dbPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(fmt.Errorf("set metadata database permissions: %w", err), s.Close())
		}
	}
	return s, nil
}

// openReadOnly opens the metadata database when it cannot be opened for
// writing: a read-only or full volume (ADR-16: boot needs a readable metadata database, not a
// writable one). Definitions and history can be read; every write fails as
// unavailable storage, which execution already tolerates. The file must
// already exist with the current schema.
func openReadOnly(ctx context.Context, path string, cause error) (*Store, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, errors.Join(cause, err)
	}
	db, err := sqlite.OpenImmutable(path)
	if err != nil {
		return nil, errors.Join(cause, err)
	}
	app, version, err := sqlite.SchemaID(ctx, db)
	if err != nil {
		return nil, errors.Join(cause, fmt.Errorf("read-only metadata database: %w", err), db.Close())
	}
	if err := sqlite.CheckSchema("metadata", ApplicationID, SchemaVersion, app, version); err != nil {
		return nil, errors.Join(cause, fmt.Errorf("read-only fallback: %w", err), db.Close())
	}
	slog.Warn("metadata database opened read-only: it cannot be opened for writing (read-only or full volume); jobs and workers run, history is not stored until a restart", "path", path, "cause", cause)
	return &Store{db: db, rdb: db, readOnly: true, stmts: sqlite.NewStmtCache(db)}, nil
}

// makePrivate removes group and other permissions. It never adds owner
// permissions and does nothing when there are none to remove, so a private
// data directory on a read-only volume, or one the operator made read-only,
// is accepted as is (ADR-16: boot needs a readable database).
func makePrivate(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0o077 == 0 {
		return nil
	}
	return os.Chmod(path, info.Mode().Perm()&^0o077)
}

func (s *Store) Close() error {
	syncErr := s.closeHistory()
	stmtErr := errors.Join(syncErr, s.stmts.Close())
	if s.readOnly {
		return errors.Join(stmtErr, s.db.Close())
	}
	return errors.Join(stmtErr, s.rdb.Close(), s.db.Close())
}

// ReadOnly reports that the metadata database was opened read-only because
// the data directory is not writable.
func (s *Store) ReadOnly() bool                 { return s.readOnly }
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// PoolStats reports how long callers waited for the writer connection and
// the read pool. Rising waits mean the database is the bottleneck.
func (s *Store) PoolStats() (writer, reader sql.DBStats) { return s.db.Stats(), s.rdb.Stats() }

func (s *Store) SchemaVersion(ctx context.Context) (int, error) {
	var version int
	err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	return version, err
}
func (s *Store) Meta(ctx context.Context, key string) (string, error) {
	var value string
	err := s.db.QueryRowContext(ctx, "SELECT value FROM meta WHERE key=?", key).Scan(&value)
	return value, err
}
func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
	return err
}

// initSchema creates the schema in a new database and verifies an existing one.
// Databases from pre-0.6 development builds carry no application_id and are
// refused rather than upgraded.
func (s *Store) initSchema(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "PRAGMA journal_mode=WAL"); err != nil {
		return err
	}
	if err := sqlite.EnsureSchema(ctx, s.db, "metadata", ApplicationID, SchemaVersion, schema); err != nil {
		return err
	}
	// idx_runs_definition_terminal was created by earlier builds and is used
	// by no query; every run insert and terminal update maintained it. Best
	// effort: a database that cannot be written now keeps it until it can.
	if _, err := s.db.ExecContext(ctx, "DROP INDEX IF EXISTS idx_runs_definition_terminal"); err != nil {
		slog.Warn("dropping an unused metadata index failed; it is retried at the next start", "error", err)
	}
	return nil
}

// ApplicationID is stored in the SQLite header of minicrond.db ("MCRN").
const ApplicationID = 0x4d43524e

const schema = `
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
);`

func (s *Store) Definitions(ctx context.Context) ([]model.Definition, error) {
	return s.definitions(ctx, s.db)
}

// ReadDefinitions is Definitions on the read pool, for API listings and
// exports. Committed writes are visible to it at once (WAL), so only callers
// that sit on the execution/admission path need the writer connection.
func (s *Store) ReadDefinitions(ctx context.Context) ([]model.Definition, error) {
	return s.definitions(ctx, s.rdb)
}

func (s *Store) definitions(ctx context.Context, db *sql.DB) ([]model.Definition, error) {
	rows, err := db.QueryContext(ctx, "SELECT definition_id,spec,revision,enabled,source FROM definitions WHERE deleted_us IS NULL ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Definition
	for rows.Next() {
		var d model.Definition
		var raw string
		var source string
		var enabled bool
		if err := rows.Scan(&d.ID, &raw, &d.Revision, &enabled, &source); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return nil, err
		}
		d.Source = source
		d.Enabled = &enabled
		out = append(out, d)
	}
	return out, rows.Err()
}

// RetentionDefinitions includes soft-deleted definitions so their run history
// continues to receive the configured retention policy.
//
// Retention is background maintenance and every delete it issues re-checks
// eligibility, so it reads from the pool rather than occupying the single
// writer connection that run transitions need.
func (s *Store) RetentionDefinitions(ctx context.Context) ([]model.Definition, error) {
	rows, err := s.rdb.QueryContext(ctx, "SELECT definition_id,spec,revision,enabled FROM definitions ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Definition
	for rows.Next() {
		var d model.Definition
		var raw string
		var enabled bool
		if err := rows.Scan(&d.ID, &raw, &d.Revision, &enabled); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return nil, err
		}
		d.Enabled = &enabled
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) Definition(ctx context.Context, name string) (model.Definition, string, error) {
	return s.definition(ctx, s.db, name)
}

// ReadDefinition is Definition on the read pool; see ReadDefinitions.
func (s *Store) ReadDefinition(ctx context.Context, name string) (model.Definition, string, error) {
	return s.definition(ctx, s.rdb, name)
}

func (s *Store) definition(ctx context.Context, db *sql.DB, name string) (model.Definition, string, error) {
	var d model.Definition
	var raw, hash string
	var source string
	var enabled bool
	err := db.QueryRowContext(ctx, "SELECT definition_id,spec,spec_hash,revision,enabled,source FROM definitions WHERE name=? AND deleted_us IS NULL", name).Scan(&d.ID, &raw, &hash, &d.Revision, &enabled, &source)
	if err != nil {
		return d, "", err
	}
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		return d, "", err
	}
	d.Source = source
	d.Enabled = &enabled
	return d, hash, nil
}

func (s *Store) ImportDefinitions(ctx context.Context, defs []model.Definition, actor string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMicro()
	for _, d := range defs {
		if err := validateAlertReferencesTx(ctx, tx, d); err != nil {
			return err
		}
		d.Source = ""
		b, hash, err := config.Canonical(d)
		if err != nil {
			return err
		}
		var id, rev int64
		var before string
		var deleted sql.NullInt64
		var source string
		err = tx.QueryRowContext(ctx, "SELECT definition_id,revision,spec,deleted_us,source FROM definitions WHERE name=?", d.Name).Scan(&id, &rev, &before, &deleted, &source)
		if err == nil && source == "config" {
			return ErrReadOnly
		}
		if errors.Is(err, sql.ErrNoRows) {
			res, execErr := tx.ExecContext(ctx, `INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?)`, d.Name, d.Kind, string(b), hash, d.IsEnabled(), now, now)
			if execErr != nil {
				return execErr
			}
			id, err = res.LastInsertId()
			if err != nil {
				return fmt.Errorf("read imported definition id: %w", err)
			}
			rev = 1
		} else if err != nil {
			return err
		} else {
			rev++
			if _, err = tx.ExecContext(ctx, "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?", d.Kind, string(b), hash, rev, d.IsEnabled(), now, id); err != nil {
				return err
			}
			if !d.IsEnabled() {
				if err = dropDefinitionQueued(ctx, tx, id, "definition_disabled", time.UnixMicro(now)); err != nil {
					return err
				}
			}
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)", id, rev, string(b), hash, actor, now); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)", now, actor, "import", d.Name, before, string(b)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// SyncConfigDefinitions atomically mirrors the main config into the registry.
// Names already owned by an API definition are never taken over.
func (s *Store) SyncConfigDefinitions(ctx context.Context, defs []model.Definition) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMicro()
	seen := make(map[string]bool, len(defs))
	for _, d := range defs {
		if err := validateAlertReferencesTx(ctx, tx, d); err != nil {
			return err
		}
		seen[d.Name] = true
		d.Source = "config"
		b, hash, err := config.Canonical(d)
		if err != nil {
			return err
		}
		var id, rev int64
		var before, oldHash, source string
		var deleted sql.NullInt64
		err = tx.QueryRowContext(ctx, "SELECT definition_id,revision,spec,spec_hash,source,deleted_us FROM definitions WHERE name=?", d.Name).Scan(&id, &rev, &before, &oldHash, &source, &deleted)
		if errors.Is(err, sql.ErrNoRows) {
			res, err := tx.ExecContext(ctx, `INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,source,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?,?)`, d.Name, d.Kind, string(b), hash, d.IsEnabled(), "config", now, now)
			if err != nil {
				return err
			}
			id, err = res.LastInsertId()
			if err != nil {
				return fmt.Errorf("read config definition id: %w", err)
			}
			rev = 1
		} else if err != nil {
			return err
		} else {
			if source != "config" {
				return fmt.Errorf("config definition %q conflicts with registry definition", d.Name)
			}
			if oldHash == hash && !deleted.Valid {
				continue
			}
			rev++
			if _, err := tx.ExecContext(ctx, "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?", d.Kind, string(b), hash, rev, d.IsEnabled(), now, id); err != nil {
				return err
			}
			if !d.IsEnabled() {
				if err := dropDefinitionQueued(ctx, tx, id, "definition_disabled", time.UnixMicro(now)); err != nil {
					return err
				}
			}
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)", id, rev, string(b), hash, "config", now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)", now, "config", "sync", d.Name, before, string(b)); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, "SELECT definition_id,name FROM definitions WHERE source='config' AND deleted_us IS NULL")
	if err != nil {
		return err
	}
	type removedDef struct {
		id   int64
		name string
	}
	var removed []removedDef
	for rows.Next() {
		var r removedDef
		if err := rows.Scan(&r.id, &r.name); err != nil {
			rows.Close()
			return err
		}
		if !seen[r.name] {
			removed = append(removed, r)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, r := range removed {
		if _, err := tx.ExecContext(ctx, "UPDATE definitions SET deleted_us=?,enabled=0,updated_us=? WHERE definition_id=?", now, now, r.id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target) VALUES(?,?,?,?)", now, "config", "remove", r.name); err != nil {
			return err
		}
		if err := dropDefinitionQueued(ctx, tx, r.id, "definition_removed", time.UnixMicro(now)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) DeleteDefinition(ctx context.Context, name, actor string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var before string
	var source string
	var definitionID int64
	if err = tx.QueryRowContext(ctx, "SELECT definition_id,spec,source FROM definitions WHERE name=? AND deleted_us IS NULL", name).Scan(&definitionID, &before, &source); err != nil {
		return err
	}
	if source == "config" {
		return ErrReadOnly
	}
	now := time.Now().UnixMicro()
	if _, err = tx.ExecContext(ctx, "UPDATE definitions SET deleted_us=?,enabled=0,updated_us=? WHERE name=?", now, now, name); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target,before) VALUES(?,?,?,?,?)", now, actor, "delete", name, before); err != nil {
		return err
	}
	if err = dropDefinitionQueued(ctx, tx, definitionID, "definition_removed", time.UnixMicro(now)); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SetEnabled(ctx context.Context, name string, enabled bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var id, revision int64
	var spec, hash string
	var source string
	if err = tx.QueryRowContext(ctx, "SELECT definition_id,revision,spec,spec_hash,source FROM definitions WHERE name=? AND deleted_us IS NULL", name).Scan(&id, &revision, &spec, &hash, &source); err != nil {
		return err
	}
	if source == "config" {
		return ErrReadOnly
	}
	now := time.Now().UnixMicro()
	revision++
	if _, err = tx.ExecContext(ctx, "UPDATE definitions SET enabled=?,revision=?,updated_us=? WHERE definition_id=?", enabled, revision, now, id); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)", id, revision, spec, hash, "api", now); err != nil {
		return err
	}
	after := fmt.Sprintf(`{"enabled":%t}`, enabled)
	if _, err = tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)", now, "api", "set_enabled", name, nil, after); err != nil {
		return err
	}
	if !enabled {
		if err = dropDefinitionQueued(ctx, tx, id, "definition_disabled", time.UnixMicro(now)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) PutDefinition(ctx context.Context, d model.Definition, expected int64, actor string) (model.Definition, error) {
	return s.putDefinition(ctx, d, expected, actor, false)
}

// CreateDefinition claims a name only if it has never been used, including by
// a deleted definition. It gives automation an atomic collision check.
func (s *Store) CreateDefinition(ctx context.Context, d model.Definition, actor string) (model.Definition, error) {
	return s.putDefinition(ctx, d, 0, actor, true)
}

func (s *Store) putDefinition(ctx context.Context, d model.Definition, expected int64, actor string, createOnly bool) (model.Definition, error) {
	d.Source = ""
	b, hash, err := config.Canonical(d)
	if err != nil {
		return d, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return d, err
	}
	defer tx.Rollback()
	if err := validateAlertReferencesTx(ctx, tx, d); err != nil {
		return d, err
	}
	now := time.Now().UnixMicro()
	var id, rev int64
	var before string
	var deleted sql.NullInt64
	var source string
	err = tx.QueryRowContext(ctx, "SELECT definition_id,revision,spec,deleted_us,source FROM definitions WHERE name=?", d.Name).Scan(&id, &rev, &before, &deleted, &source)
	if err == nil && source == "config" {
		return d, ErrReadOnly
	}
	if errors.Is(err, sql.ErrNoRows) {
		res, e := tx.ExecContext(ctx, `INSERT INTO definitions(name,kind,spec,spec_hash,revision,enabled,created_us,updated_us) VALUES(?,?,?,?,1,?,?,?)`, d.Name, d.Kind, string(b), hash, d.IsEnabled(), now, now)
		if e != nil {
			return d, e
		}
		id, err = res.LastInsertId()
		if err != nil {
			return d, fmt.Errorf("read definition id: %w", err)
		}
		rev = 1
	} else if err != nil {
		return d, err
	} else {
		if createOnly {
			return d, fmt.Errorf("%w: definition name %q already exists", ErrRevisionConflict, d.Name)
		}
		if !deleted.Valid && expected != 0 && expected != rev {
			return d, fmt.Errorf("%w: expected %d, current %d", ErrRevisionConflict, expected, rev)
		}
		if deleted.Valid && expected != 0 {
			return d, fmt.Errorf("%w: definition was deleted", ErrRevisionConflict)
		}
		rev++
		if _, err = tx.ExecContext(ctx, "UPDATE definitions SET kind=?,spec=?,spec_hash=?,revision=?,enabled=?,updated_us=?,deleted_us=NULL WHERE definition_id=?", d.Kind, string(b), hash, rev, d.IsEnabled(), now, id); err != nil {
			return d, err
		}
		if !d.IsEnabled() {
			if err = dropDefinitionQueued(ctx, tx, id, "definition_disabled", time.UnixMicro(now)); err != nil {
				return d, err
			}
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO definition_revisions(definition_id,revision,spec,spec_hash,actor,at_us) VALUES(?,?,?,?,?,?)", id, rev, string(b), hash, actor, now); err != nil {
		return d, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO audit(at_us,actor,action,target,before,after) VALUES(?,?,?,?,?,?)", now, actor, "update", d.Name, before, string(b)); err != nil {
		return d, err
	}
	if err = tx.Commit(); err != nil {
		return d, err
	}
	d.ID = id
	d.Revision = rev
	return d, nil
}

func (s *Store) IdempotentRun(ctx context.Context, principal, operation, key, requestHash string) (string, error) {
	var runID, existingHash string
	err := s.db.QueryRowContext(ctx, "SELECT run_id,request_hash FROM idempotency WHERE principal=? AND operation=? AND key=? AND created_us>?", principal, operation, key, time.Now().Add(-24*time.Hour).UnixMicro()).Scan(&runID, &existingHash)
	if err != nil {
		return "", fmt.Errorf("read idempotency reservation: %w", err)
	}
	if existingHash != requestHash {
		return "", fmt.Errorf("read idempotency reservation: %w", ErrIdempotencyConflict)
	}
	return runID, nil
}
func (s *Store) SaveIdempotency(ctx context.Context, principal, operation, key, requestHash, runID string) error {
	now := time.Now()
	res, err := s.db.ExecContext(ctx, `INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES(?,?,?,?,?,?)
		ON CONFLICT(principal,operation,key) DO UPDATE SET request_hash=excluded.request_hash,run_id=excluded.run_id,created_us=excluded.created_us
		WHERE idempotency.created_us<=?`, principal, operation, key, requestHash, runID, now.UnixMicro(), now.Add(-24*time.Hour).UnixMicro())
	if err != nil {
		return fmt.Errorf("save idempotency reservation: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read idempotency reservation result: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("save idempotency reservation: %w", ErrIdempotencyKeyExists)
	}
	return nil
}

// CreateRun stores a new run row. Under deferred history sync (ADR-23)
// it is committed relaxed: it survives a daemon crash at once and a power
// loss after the next sync, about 2 s later.
func (s *Store) CreateRun(ctx context.Context, r model.Run) error {
	return s.createRun(ctx, r, false)
}

// CreateRunSynced stores a new run row with the configured durability, for
// on_history_unavailable = "skip" jobs (ADR-19 promises them a durable row).
func (s *Store) CreateRunSynced(ctx context.Context, r model.Run) error {
	return s.createRun(ctx, r, true)
}

func (s *Store) createRun(ctx context.Context, r model.Run, synced bool) error {
	_, err := s.execHistory(ctx, synced, createRunSQL, runArgs(r)...)
	if err != nil {
		return fmt.Errorf("create run %s: %w", r.ID, err)
	}
	return nil
}

const createRunSQL = `INSERT INTO runs(run_id,definition_id,job,kind,revision,definition_hash,status,end_reason,trigger,attempt,parent_run_id,scheduled_for_us,missed_count,boot_id,queued_us,ended_us,log_ref) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

func runArgs(r model.Run) []any {
	return []any{r.ID, r.DefinitionID, r.Job, r.Kind, r.Revision, r.DefinitionHash, r.Status, nullString(r.EndReason), r.Trigger, r.Attempt, nullString(r.ParentRunID), timePtrUS(r.ScheduledFor), r.MissedCount, r.BootID, r.QueuedAt.UnixMicro(), timePtrUS(r.EndedAt), r.LogRef}
}

// AdmitIdempotentRun atomically reserves/reuses a key and creates its pending
// run. The returned replay ID is non-empty when a still-live key already won.
func (s *Store) AdmitIdempotentRun(ctx context.Context, r model.Run, principal, operation, key, requestHash string) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	existingID, err := reserveIdempotency(ctx, tx, principal, operation, key, requestHash)
	if err != nil || existingID != "" {
		return existingID, err
	}
	if _, err = tx.ExecContext(ctx, createRunSQL, runArgs(r)...); err != nil {
		return "", err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO idempotency(principal,operation,key,request_hash,run_id,created_us) VALUES(?,?,?,?,?,?)", principal, operation, key, requestHash, r.ID, time.Now().UnixMicro()); err != nil {
		return "", err
	}
	return "", tx.Commit()
}

// reserveIdempotency returns the run ID of a still-live key (replay) or clears
// an expired one so the caller can insert a new reservation in tx.
func reserveIdempotency(ctx context.Context, tx *sql.Tx, principal, operation, key, requestHash string) (string, error) {
	now := time.Now()
	var existingID, existingHash string
	var created int64
	err := tx.QueryRowContext(ctx, "SELECT run_id,request_hash,created_us FROM idempotency WHERE principal=? AND operation=? AND key=?", principal, operation, key).Scan(&existingID, &existingHash, &created)
	if err == nil && created > now.Add(-24*time.Hour).UnixMicro() {
		if existingHash != requestHash {
			return "", fmt.Errorf("admit idempotent run: %w", ErrIdempotencyConflict)
		}
		return existingID, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err == nil {
		if _, err = tx.ExecContext(ctx, "DELETE FROM idempotency WHERE principal=? AND operation=? AND key=?", principal, operation, key); err != nil {
			return "", err
		}
	}
	return "", nil
}
func (s *Store) StartRun(ctx context.Context, id string, pid, pgid int, startID string, at time.Time) error {
	// Relaxed (ADR-18): the process identity is only used to stop orphans
	// after a daemon crash in the same boot, and recovery treats a pending run
	// like a running one.
	res, err := s.execRelaxedPrepared(ctx, startRunSQL, pid, pgid, startID, at.UnixMicro(), id)
	if err != nil {
		return fmt.Errorf("start run %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read start result for run %s: %w", id, err)
	}
	if n != 1 {
		return fmt.Errorf("start run %s: %w", id, ErrInvalidTransition)
	}
	return nil
}
func (s *Store) FinishRun(ctx context.Context, id, status, reason string, code *int, signal string, at time.Time, bytes int64, truncated bool) error {
	return s.FinishRunWithUsage(ctx, id, status, reason, code, signal, at, bytes, truncated, nil)
}

// FinishRunWithUsage commits accounting atomically with the terminal state.
// Under deferred history sync (ADR-23) it is committed relaxed, like
// CreateRun.
func (s *Store) FinishRunWithUsage(ctx context.Context, id, status, reason string, code *int, signal string, at time.Time, bytes int64, truncated bool, usage *model.ResourceUsage) error {
	return s.finishRun(ctx, false, id, status, reason, code, signal, at, bytes, truncated, usage)
}

// FinishRunSynced is FinishRunWithUsage with the configured durability, for
// on_history_unavailable = "skip" jobs.
func (s *Store) FinishRunSynced(ctx context.Context, id, status, reason string, code *int, signal string, at time.Time, bytes int64, truncated bool, usage *model.ResourceUsage) error {
	return s.finishRun(ctx, true, id, status, reason, code, signal, at, bytes, truncated, usage)
}

func (s *Store) finishRun(ctx context.Context, synced bool, id, status, reason string, code *int, signal string, at time.Time, bytes int64, truncated bool, usage *model.ResourceUsage) error {
	var user, system, rss any
	if usage != nil {
		user, system, rss = usage.UserCPUUS, usage.SystemCPUUS, usage.PeakRSSBytes
	}
	res, err := s.execHistory(ctx, synced, finishRunSQL, status, reason, code, nullString(signal), at.UnixMicro(), bytes, truncated, user, system, rss, id, status)
	if err != nil {
		return fmt.Errorf("finish run %s: %w", id, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read finish result for run %s: %w", id, err)
	}
	if n != 1 {
		return fmt.Errorf("finish run %s: %w", id, ErrInvalidTransition)
	}
	return nil
}

const startRunSQL = "UPDATE runs SET status='running',pid=?,pgid=?,process_start_id=?,started_us=? WHERE run_id=? AND status='pending'"

const finishRunSQL = "UPDATE runs SET status=?,end_reason=?,exit_code=?,signal=?,ended_us=?,log_bytes=?,log_truncated=?,user_cpu_us=?,system_cpu_us=?,peak_rss_bytes=? WHERE run_id=? AND (status IN ('pending','running') OR status=?)"

// Recoverable and Recover repeat the predicate of the partial index
// idx_runs_active word for word: SQLite uses a partial index only when the
// query's WHERE clause contains its condition, and otherwise scans the whole
// run history at every start.
func (s *Store) Recoverable(ctx context.Context) ([]model.Run, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT run_id,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,'') FROM runs WHERE status IN ('queued','pending','running') AND status<>'queued'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Run
	for rows.Next() {
		var r model.Run
		if err := rows.Scan(&r.ID, &r.BootID, &r.PID, &r.PGID, &r.ProcessStartID); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *Store) Recover(ctx context.Context) error {
	now := time.Now().UnixMicro()
	// A queued run without a queue row can never drain or expire (impossible by
	// construction; repaired here so it cannot stay active forever).
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET status='interrupted',end_reason='crash_recovery',ended_us=?
		WHERE status IN ('queued','pending','running') AND (status<>'queued' OR run_id NOT IN (SELECT run_id FROM exec_queue))`, now)
	return err
}
func (s *Store) Runs(ctx context.Context, job string, limit int) ([]model.Run, error) {
	return s.RunsPage(ctx, job, min(max(limit, 1), 500), "", "")
}

// RunsPage returns runs in a stable newest-first order. before is the run ID
// at the end of the previous page, so new runs cannot shift later pages.
func (s *Store) RunsPage(ctx context.Context, job string, limit int, before, filter string) ([]model.Run, error) {
	limit = min(max(limit, 1), 501)
	q := `SELECT run_id,definition_id,job,kind,revision,definition_hash,status,COALESCE(end_reason,''),trigger,attempt,COALESCE(parent_run_id,''),scheduled_for_us,missed_count,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,''),exit_code,COALESCE(signal,''),queued_us,started_us,ended_us,COALESCE(log_ref,''),log_bytes,log_truncated,user_cpu_us,system_cpu_us,peak_rss_bytes FROM runs`
	var args []any
	var conditions []string
	if job != "" {
		conditions = append(conditions, "job=?")
		args = append(args, job)
	}
	switch filter {
	case "failed":
		conditions = append(conditions, "status IN ('failed','timeout','interrupted')")
	case "scheduled":
		conditions = append(conditions, "trigger='schedule'")
	case "manual":
		conditions = append(conditions, "trigger='manual'")
	case "active":
		conditions = append(conditions, "status IN ('queued','pending','running')")
	}
	if before != "" {
		var queued int64
		if err := s.rdb.QueryRowContext(ctx, "SELECT queued_us FROM runs WHERE run_id=?", before).Scan(&queued); err != nil {
			return nil, err
		}
		conditions = append(conditions, "(queued_us < ? OR (queued_us = ? AND run_id < ?))")
		args = append(args, queued, queued, before)
	}
	if len(conditions) > 0 {
		q += " WHERE " + strings.Join(conditions, " AND ")
	}
	q += " ORDER BY queued_us DESC, run_id DESC LIMIT ?"
	args = append(args, limit)
	rows, err := s.rdb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]model.Run, 0)
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *Store) RunMetrics(ctx context.Context, since, now time.Time, buckets int) (RunMetrics, error) {
	buckets = min(max(buckets, 1), 288)
	out := RunMetrics{Buckets: make([]RunMetricBucket, buckets)}
	// A sample can contribute to the window-wide/job percentiles, a bucket
	// percentile, or both. Keeping one record avoids three duration copies
	// for the common case where a run starts and ends in the same window.
	type durationSample struct {
		value  int64
		job    int32
		bucket int16
	}
	var samples []durationSample
	var durationCount int
	var jobs []*RunJobMetrics
	var jobDurationCounts []int
	bucketDurationCounts := make([]int, buckets)
	queuedDiff := make([]int, buckets+1)
	activeDiff := make([]int, buckets+1)
	jobStats := make(map[string]int32)
	startUS, endUS := since.UnixMicro(), now.UnixMicro()
	windowUS := max(endUS-startUS, 1)
	bucketIndex := func(us int64) int {
		return min(buckets-1, max(0, int((us-startUS)*int64(buckets)/windowUS)))
	}
	bucketSample := func(i int) int64 {
		return startUS + (int64(i)*windowUS)/int64(buckets) + windowUS/int64(buckets)/2
	}
	addInterval := func(diff []int, from, until int64) {
		first := sort.Search(buckets, func(i int) bool { return bucketSample(i) >= from })
		last := sort.Search(buckets, func(i int) bool { return bucketSample(i) >= until })
		if first < last {
			diff[first]++
			diff[last]--
		}
	}
	isFailed := func(status string) bool {
		return status == "failed" || status == "timeout" || status == "interrupted"
	}
	isActive := func(status string) bool { return status == "queued" || status == "pending" || status == "running" }
	jobEntry := func(name string) *RunJobMetrics {
		index, ok := jobStats[name]
		if !ok {
			index = int32(len(jobs))
			jobStats[name] = index
			entry := &RunJobMetrics{Name: name}
			jobs = append(jobs, entry)
			jobDurationCounts = append(jobDurationCounts, 0)
		}
		return jobs[index]
	}

	rows, err := s.rdb.QueryContext(ctx, `SELECT job,status,queued_us,started_us,ended_us FROM runs WHERE queued_us>=? OR ended_us>=? OR status IN ('queued','pending','running')`, startUS, startUS)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rowCount := 0; rows.Next(); rowCount++ {
		// The query honors ctx, but the aggregation below is CPU work on rows
		// already fetched; check between batches so a canceled or timed-out
		// request stops using CPU promptly.
		if rowCount&metricsCheckMask == 0 {
			if err := ctx.Err(); err != nil {
				return out, err
			}
		}
		var job, status string
		var queuedUS int64
		var started, ended sql.NullInt64
		if err := rows.Scan(&job, &status, &queuedUS, &started, &ended); err != nil {
			return out, err
		}
		hasDuration := started.Valid && ended.Valid && ended.Int64 >= started.Int64
		sample := durationSample{job: -1, bucket: -1}
		if hasDuration {
			sample.value = (ended.Int64 - started.Int64) / 1000
		}
		queuedInWindow := queuedUS >= startUS && queuedUS <= endUS
		if queuedInWindow {
			out.Total++
			entry := jobEntry(job)
			entry.Total++
			if status == "succeeded" {
				out.Succeeded++
				entry.Succeeded++
			} else if isFailed(status) {
				out.Failed++
				entry.Failed++
			}
			if hasDuration {
				sample.job = jobStats[job]
				durationCount++
				jobDurationCounts[sample.job]++
			}
		}
		if isActive(status) {
			entry := jobEntry(job)
			entry.Active++
			if status == "pending" || status == "queued" {
				out.Queued++
			} else {
				out.Active++
			}
		}
		if ended.Valid && ended.Int64 >= startUS && ended.Int64 <= endUS {
			index := bucketIndex(ended.Int64)
			if status == "succeeded" {
				out.Buckets[index].Success++
			} else if isFailed(status) {
				out.Buckets[index].Failure++
			}
			if hasDuration {
				sample.bucket = int16(index)
				bucketDurationCounts[index]++
			}
		}
		if sample.job >= 0 || sample.bucket >= 0 {
			samples = append(samples, sample)
		}
		endedUS := endUS + 1
		if ended.Valid && ended.Int64 < endedUS {
			endedUS = ended.Int64
		}
		queuedUntil := endedUS
		if started.Valid && started.Int64 < queuedUntil {
			queuedUntil = started.Int64
		}
		addInterval(queuedDiff, queuedUS, queuedUntil)
		if started.Valid {
			addInterval(activeDiff, started.Int64, endedUS)
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	queuedNow, activeNow := 0, 0
	for i := range buckets {
		queuedNow += queuedDiff[i]
		activeNow += activeDiff[i]
		out.Buckets[i].Queued = queuedNow
		out.Buckets[i].Active = activeNow
	}
	guard := sortGuard{ctx: ctx}
	if err := guard.run(func() {
		slices.SortFunc(samples, func(a, b durationSample) int { guard.check(); return cmp.Compare(a.value, b.value) })
	}); err != nil {
		return out, err
	}
	globalP50, globalP95 := percentileRanks(durationCount)
	globalSeen := 0
	jobSeen := make([]int, len(jobs))
	jobP50, jobP95 := make([]int, len(jobs)), make([]int, len(jobs))
	for i, count := range jobDurationCounts {
		jobP50[i], jobP95[i] = percentileRanks(count)
	}
	bucketSeen := make([]int, buckets)
	bucketP50, bucketP95 := make([]int, buckets), make([]int, buckets)
	for i, count := range bucketDurationCounts {
		bucketP50[i], bucketP95[i] = percentileRanks(count)
	}
	for _, sample := range samples {
		if sample.job >= 0 {
			if globalSeen == globalP50 {
				v := sample.value
				out.DurationP50MS = &v
			}
			if globalSeen == globalP95 {
				v := sample.value
				out.DurationP95MS = &v
			}
			globalSeen++
			index := int(sample.job)
			if jobSeen[index] == jobP50[index] {
				v := sample.value
				jobs[index].DurationP50MS = &v
			}
			if jobSeen[index] == jobP95[index] {
				v := sample.value
				jobs[index].DurationP95MS = &v
			}
			jobSeen[index]++
		}
		if sample.bucket >= 0 {
			index := int(sample.bucket)
			if bucketSeen[index] == bucketP50[index] {
				v := sample.value
				out.Buckets[index].DurationP50MS = &v
			}
			if bucketSeen[index] == bucketP95[index] {
				v := sample.value
				out.Buckets[index].DurationP95MS = &v
			}
			bucketSeen[index]++
		}
	}
	for _, entry := range jobs {
		out.Jobs = append(out.Jobs, *entry)
	}
	slices.SortFunc(out.Jobs, func(a, b RunJobMetrics) int {
		return cmp.Or(cmp.Compare(b.Total, a.Total), cmp.Compare(a.Name, b.Name))
	})
	return out, nil
}

// metricsCheckMask makes metrics loops look at ctx every metricsCheckMask+1
// rows or comparisons: rarely enough to be free, often enough to stop within
// microseconds-to-milliseconds of cancellation.
const metricsCheckMask = 1<<10 - 1

// sortCanceled carries a context error out of slices.SortFunc, which has no
// early-exit of its own.
type sortCanceled struct{ err error }

// sortGuard lets a sort comparator give up when ctx ends: call check from the
// comparator and run the sort inside run. It checks ctx about every
// metricsCheckMask+1 comparisons. The comparator calls check directly rather
// than through a wrapper, which keeps the extra cost per comparison to a counter.
type sortGuard struct {
	ctx   context.Context
	calls int
}

func (g *sortGuard) check() {
	if g.calls++; g.calls&metricsCheckMask == 0 {
		if err := g.ctx.Err(); err != nil {
			panic(sortCanceled{err})
		}
	}
}

// run executes sort and returns ctx's error if the sort was abandoned, in
// which case the data is left in an unspecified order.
func (g *sortGuard) run(sort func()) (err error) {
	defer func() {
		if v := recover(); v != nil {
			canceled, ok := v.(sortCanceled)
			if !ok {
				panic(v)
			}
			err = canceled.err
		}
	}()
	sort()
	return g.ctx.Err()
}

func percentileRanks(count int) (int, int) {
	if count == 0 {
		return -1, -1
	}
	return min(count-1, int(float64(count)*0.5)), min(count-1, int(float64(count)*0.95))
}

func (s *Store) Run(ctx context.Context, id string) (model.Run, error) {
	return s.run(ctx, s.db, id)
}

// ReadRun is Run on the read pool for API lookups that do not feed a state
// transition; see ReadDefinitions.
func (s *Store) ReadRun(ctx context.Context, id string) (model.Run, error) {
	return s.run(ctx, s.rdb, id)
}

func (s *Store) run(ctx context.Context, db *sql.DB, id string) (model.Run, error) {
	row := db.QueryRowContext(ctx, `SELECT run_id,definition_id,job,kind,revision,definition_hash,status,COALESCE(end_reason,''),trigger,attempt,COALESCE(parent_run_id,''),scheduled_for_us,missed_count,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,''),exit_code,COALESCE(signal,''),queued_us,started_us,ended_us,COALESCE(log_ref,''),log_bytes,log_truncated,user_cpu_us,system_cpu_us,peak_rss_bytes FROM runs WHERE run_id=?`, id)
	return scanRun(row)
}

func (s *Store) ScheduledRun(ctx context.Context, definitionID int64, scheduled time.Time) (model.Run, error) {
	row := s.db.QueryRowContext(ctx, `SELECT run_id,definition_id,job,kind,revision,definition_hash,status,COALESCE(end_reason,''),trigger,attempt,COALESCE(parent_run_id,''),scheduled_for_us,missed_count,COALESCE(boot_id,''),COALESCE(pid,0),COALESCE(pgid,0),COALESCE(process_start_id,''),exit_code,COALESCE(signal,''),queued_us,started_us,ended_us,COALESCE(log_ref,''),log_bytes,log_truncated,user_cpu_us,system_cpu_us,peak_rss_bytes FROM runs WHERE definition_id=? AND scheduled_for_us=? AND trigger='schedule'`, definitionID, scheduled.UnixMicro())
	return scanRun(row)
}

type scanner interface{ Scan(...any) error }

func scanRun(row scanner) (model.Run, error) {
	var r model.Run
	var scheduled, started, ended sql.NullInt64
	var queued int64
	var code, user, system, rss sql.NullInt64
	err := row.Scan(&r.ID, &r.DefinitionID, &r.Job, &r.Kind, &r.Revision, &r.DefinitionHash, &r.Status, &r.EndReason, &r.Trigger, &r.Attempt, &r.ParentRunID, &scheduled, &r.MissedCount, &r.BootID, &r.PID, &r.PGID, &r.ProcessStartID, &code, &r.Signal, &queued, &started, &ended, &r.LogRef, &r.LogBytes, &r.LogTruncated, &user, &system, &rss)
	if err != nil {
		return r, err
	}
	if user.Valid && system.Valid && rss.Valid {
		r.ResourceUsage = &model.ResourceUsage{UserCPUUS: user.Int64, SystemCPUUS: system.Int64, PeakRSSBytes: rss.Int64}
	}
	r.QueuedAt = time.UnixMicro(queued)
	if scheduled.Valid {
		t := time.UnixMicro(scheduled.Int64)
		r.ScheduledFor = &t
	}
	if started.Valid {
		t := time.UnixMicro(started.Int64)
		r.StartedAt = &t
	}
	if ended.Valid {
		t := time.UnixMicro(ended.Int64)
		r.EndedAt = &t
	}
	if code.Valid {
		v := int(code.Int64)
		r.ExitCode = &v
	}
	return r, nil
}

// RetentionCandidate is a run eligible for deletion and its position in the
// stable newest-first ordering used to resume a sweep after this page.
type RetentionCandidate struct {
	ID     string
	SortUS int64
}

// RetentionCandidates returns at most limit eligible runs after cursor. A
// protected idempotency key is skipped while its 24-hour window is active. The
// scan runs on the read pool; DeleteRuns re-checks eligibility when it deletes.
func (s *Store) RetentionCandidates(ctx context.Context, definitionID int64, keep int, olderThan time.Time, cursor *RetentionCandidate, limit int) ([]RetentionCandidate, error) {
	if limit <= 0 {
		return nil, errors.New("retention page limit must be positive")
	}
	countEnabled := keep > 0
	boundaryOffset := max(keep, 1) - 1 // The newest terminal run always survives.
	var after, sortUS int64
	var id string
	if cursor != nil {
		after, sortUS, id = 1, cursor.SortUS, cursor.ID
	}
	rows, err := s.rdb.QueryContext(ctx, `
WITH newest AS (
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
ORDER BY sort_us DESC,r.run_id DESC LIMIT ?`,
		definitionID, definitionID, boundaryOffset, definitionID, countEnabled, !olderThan.IsZero(), olderThan.UnixMicro(),
		time.Now().Add(-24*time.Hour).UnixMicro(), after, sortUS, sortUS, id, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RetentionCandidate
	for rows.Next() {
		var candidate RetentionCandidate
		if err := rows.Scan(&candidate.ID, &candidate.SortUS); err != nil {
			return nil, err
		}
		out = append(out, candidate)
	}
	return out, rows.Err()
}
func (s *Store) DeleteRun(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM runs WHERE run_id=? AND status NOT IN ('pending','running','queued')
		AND NOT EXISTS (SELECT 1 FROM idempotency WHERE idempotency.run_id=runs.run_id AND created_us>?)`, id, time.Now().Add(-24*time.Hour).UnixMicro())
	return err
}

// DeleteRuns applies the same terminal and idempotency guards as DeleteRun
// to one retention page in a single atomic statement.
func (s *Store) DeleteRuns(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, 0, len(ids)+1)
	for _, id := range ids {
		args = append(args, id)
	}
	args = append(args, time.Now().Add(-24*time.Hour).UnixMicro())
	query := `DELETE FROM runs WHERE run_id IN (` + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + `)
		AND status NOT IN ('pending','running','queued')
		AND NOT EXISTS (SELECT 1 FROM idempotency WHERE idempotency.run_id=runs.run_id AND created_us>?)`
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

func (s *Store) ScheduleState(ctx context.Context, definitionID int64) (anchor, last, next time.Time, hash string, err error) {
	var anchorUS int64
	var lastUS, nextUS sql.NullInt64
	err = s.db.QueryRowContext(ctx, "SELECT anchor_us,last_fire_us,next_fire_us,schedule_hash FROM schedule_state WHERE definition_id=?", definitionID).Scan(&anchorUS, &lastUS, &nextUS, &hash)
	if err != nil {
		return time.Time{}, time.Time{}, time.Time{}, "", err
	}
	anchor = time.UnixMicro(anchorUS)
	if lastUS.Valid {
		last = time.UnixMicro(lastUS.Int64)
	}
	if nextUS.Valid {
		next = time.UnixMicro(nextUS.Int64)
	}
	return anchor, last, next, hash, nil
}

// LastScheduledFire returns the newest scheduled occurrence that has a run
// row (run, skipped, missed or caught up), or the zero time when there is none.
// Every scheduled fire stores such a row, so this bounds the last fire even
// when a relaxed schedule_state write was lost.
func (s *Store) LastScheduledFire(ctx context.Context, definitionID int64) (time.Time, error) {
	var us sql.NullInt64
	err := s.db.QueryRowContext(ctx, "SELECT MAX(scheduled_for_us) FROM runs WHERE definition_id=? AND trigger='schedule' AND scheduled_for_us IS NOT NULL", definitionID).Scan(&us)
	if err != nil || !us.Valid {
		return time.Time{}, err
	}
	return time.UnixMicro(us.Int64), nil
}

func (s *Store) ScheduleNextBatch(ctx context.Context) (map[int64]time.Time, error) {
	rows, err := s.rdb.QueryContext(ctx, "SELECT definition_id,next_fire_us FROM schedule_state WHERE next_fire_us IS NOT NULL")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[int64]time.Time)
	for rows.Next() {
		var id, next int64
		if err := rows.Scan(&id, &next); err != nil {
			return nil, err
		}
		out[id] = time.UnixMicro(next).UTC()
	}
	return out, rows.Err()
}

func (s *Store) ScheduleNext(ctx context.Context, definitionID int64) (time.Time, error) {
	var nextUS sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT next_fire_us FROM schedule_state WHERE definition_id=?", definitionID).Scan(&nextUS); err != nil {
		return time.Time{}, err
	}
	if !nextUS.Valid {
		return time.Time{}, nil
	}
	return time.UnixMicro(nextUS.Int64).UTC(), nil
}

func (s *Store) SetScheduleState(ctx context.Context, definitionID int64, hash string, anchor, last time.Time) error {
	return s.setScheduleState(ctx, definitionID, hash, anchor, last, time.Time{})
}

func (s *Store) SetScheduleStateWithNext(ctx context.Context, definitionID int64, hash string, anchor, last, next time.Time) error {
	return s.setScheduleState(ctx, definitionID, hash, anchor, last, next)
}

const setScheduleStateSQL = `INSERT INTO schedule_state(definition_id,schedule_hash,anchor_us,last_fire_us,next_fire_us) VALUES(?,?,?,?,?) ON CONFLICT(definition_id) DO UPDATE SET schedule_hash=excluded.schedule_hash,anchor_us=excluded.anchor_us,last_fire_us=excluded.last_fire_us,next_fire_us=excluded.next_fire_us`

func (s *Store) setScheduleState(ctx context.Context, definitionID int64, hash string, anchor, last, next time.Time) error {
	var lastUS, nextUS any
	if !last.IsZero() {
		lastUS = last.UnixMicro()
	}
	if !next.IsZero() {
		nextUS = next.UnixMicro()
	}
	// Relaxed (ADR-18): after a power loss the scheduler takes the last fire
	// from the newest scheduled run row (LastScheduledFire), which is
	// committed with the configured durability, and next_fire is display only.
	_, err := s.execRelaxedPrepared(ctx, setScheduleStateSQL, definitionID, hash, anchor.UnixMicro(), lastUS, nextUS)
	return err
}

// PruneMetadata removes expired replay keys and bounds audit/revision growth.
func (s *Store) PruneMetadata(ctx context.Context, auditKeep int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "DELETE FROM idempotency WHERE created_us<=?", time.Now().Add(-24*time.Hour).UnixMicro()); err != nil {
		return err
	}
	// One index seek finds the oldest retained id; NOT IN would materialize
	// every retained id on each sweep.
	if _, err = tx.ExecContext(ctx, "DELETE FROM audit WHERE id <= (SELECT id FROM audit ORDER BY id DESC LIMIT 1 OFFSET ?)", auditKeep); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM definition_revisions WHERE (definition_id,revision) NOT IN (
		SELECT definition_id,revision FROM (SELECT definition_id,revision,ROW_NUMBER() OVER (PARTITION BY definition_id ORDER BY revision DESC) AS n FROM definition_revisions) WHERE n<=100)`); err != nil {
		return err
	}
	return tx.Commit()
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func timePtrUS(v *time.Time) any {
	if v == nil {
		return nil
	}
	return v.UnixMicro()
}
