package config

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/robfig/cron/v3"

	"github.com/khanhicetea/minicrond/internal/model"
	"github.com/khanhicetea/minicrond/internal/trustedpath"
)

type Config struct {
	Server    Server             `toml:"server" json:"server"`
	Scheduler Scheduler          `toml:"scheduler" json:"scheduler"`
	Queue     Queue              `toml:"queue" json:"queue"`
	Storage   Storage            `toml:"storage" json:"storage"`
	Logs      Logs               `toml:"logs" json:"logs"`
	Reads     Reads              `toml:"reads" json:"reads"`
	Defaults  model.Definition   `toml:"defaults" json:"-"`
	Init      []model.Definition `toml:"init" json:"-"`
	Jobs      []model.Definition `toml:"job" json:"-"`
	Workers   []model.Definition `toml:"worker" json:"-"`
}

type Server struct {
	Bind                string `toml:"bind" json:"bind"`
	TCPEnabled          *bool  `toml:"tcp_enabled" json:"tcp_enabled,omitempty"`
	UnixSocket          *bool  `toml:"unix_socket" json:"unix_socket,omitempty"`
	AllowInsecureRemote bool   `toml:"allow_insecure_remote" json:"allow_insecure_remote,omitempty"`
}

func (s Server) TCPOn() bool { return s.TCPEnabled == nil || *s.TCPEnabled }

func (s Server) UnixOn() bool { return s.UnixSocket == nil || *s.UnixSocket }

type Scheduler struct {
	TrustedPath       []string `toml:"trusted_path" json:"trusted_path,omitempty"`
	Timezone          string   `toml:"timezone" json:"timezone"`
	MaxConcurrentRuns int      `toml:"max_concurrent_runs" json:"max_concurrent_runs"`
	// ShutdownGrace is measured in seconds: at daemon shutdown each run's
	// grace is capped at this value. 0 (the default) keeps every definition's
	// own grace.
	ShutdownGrace int `toml:"shutdown_grace" json:"shutdown_grace,omitempty"`
}

// Queue bounds the durable execution queue and the pending-retry budget
// (ADR-9). A zero numeric value selects the default.
type Queue struct {
	// Enabled false restores the pre-queue behavior: a trigger that finds
	// max_concurrent_runs full is recorded skipped/queue_full.
	Enabled *bool `toml:"enabled" json:"enabled,omitempty"`
	// MaxItems is the total number of queued runs; MaxPerJob the share of one
	// definition.
	MaxItems  int `toml:"max_items" json:"max_items"`
	MaxPerJob int `toml:"max_per_job" json:"max_per_job"`
	// MaxBytes is measured in KiB of persisted queue payload.
	MaxBytes int `toml:"max_bytes" json:"max_bytes"`
	// MaxAge is measured in seconds a run may wait for capacity.
	MaxAge int `toml:"max_age" json:"max_age"`
	// DrainRate is the maximum number of queued runs started per second.
	DrainRate int `toml:"drain_rate" json:"drain_rate"`
	// MaxPendingRetries caps retries waiting for their retry_delay.
	MaxPendingRetries int `toml:"max_pending_retries" json:"max_pending_retries"`
}

func (q Queue) On() bool { return q.Enabled == nil || *q.Enabled }

type Storage struct {
	KeepRunsDefault int `toml:"keep_runs_default" json:"keep_runs_default"`
	// KeepForDefault is measured in days.
	KeepForDefault int `toml:"keep_for_default" json:"keep_for_default"`
	AuditKeep      int `toml:"audit_keep" json:"audit_keep"`
	// Synchronous is the SQLite synchronous mode for both databases: "full"
	// (the default) or "normal". In WAL mode "normal" survives a daemon crash
	// but can lose the last commits on power loss.
	Synchronous string `toml:"synchronous" json:"synchronous"`
}
type Logs struct {
	Backend string `toml:"backend" json:"backend"`
	// MaxLine is measured in KiB.
	MaxLine int `toml:"max_line" json:"max_line"`
	// WorkerFlushInterval is measured in minutes.
	WorkerFlushInterval int `toml:"worker_flush_interval" json:"worker_flush_interval"`
	// DBKeepFor is measured in days.
	DBKeepFor int `toml:"db_keep_for" json:"db_keep_for"`
	// DBPruneAt is the daily local time ("HH:MM") the prune sweep runs.
	DBPruneAt string `toml:"db_prune_at" json:"db_prune_at"`
	// DBMaxSize is measured in MiB. When the log archive holds more, the
	// daily prune also removes the oldest chunks. 0 disables the size budget.
	DBMaxSize int `toml:"db_max_size" json:"db_max_size"`
	// Durability selects when accepted log lines are fsynced: "batch" (the
	// default) writes every line through to the file at once and groups the
	// fsync on SyncInterval/SyncMaxDirty; "frame" fsyncs every line, which caps
	// throughput at the disk's fsync rate.
	Durability string `toml:"durability" json:"durability"`

	// Batch-durability window (ignored when Durability is "frame").
	// SyncInterval is measured in milliseconds: dirty log buffers are fsynced
	// this long after the first unsynced write. 0 uses the default (2000).
	SyncInterval int `toml:"sync_interval" json:"sync_interval"`
	// SyncMaxDirty is measured in KiB: a run's buffer is fsynced at once when it
	// holds this much unsynced output. 0 uses the default (1024).
	SyncMaxDirty int `toml:"sync_max_dirty" json:"sync_max_dirty"`

	// Log disk budget (ADR-10). Both limits outrank retention age: when one is
	// exceeded the oldest completed runs' logs are deleted early.
	// DiskBudget is measured in MiB: the most the log tiers (archive database
	// and WAL, sealed and live buffers; not the quarantine) may occupy.
	// Reclamation starts at 90% of it and stops at 80%. 0 (the default) sets no
	// byte budget.
	DiskBudget int `toml:"disk_budget" json:"disk_budget"`
	// DiskMinFree is measured in MiB: the free space to keep on the filesystem
	// holding the data directory. Omitted selects the default (512); an explicit
	// 0 disables the headroom rule.
	DiskMinFree *int `toml:"disk_min_free" json:"disk_min_free"`
	// Quarantine purge policy (ADR-10); the default keeps quarantined data
	// forever. QuarantineKeepFor is measured in days and QuarantineMaxSize in
	// MiB; 0 disables each.
	QuarantineKeepFor int `toml:"quarantine_keep_for" json:"quarantine_keep_for"`
	QuarantineMaxSize int `toml:"quarantine_max_size" json:"quarantine_max_size"`
}

// DefaultDiskMinFreeMiB is the headroom kept free when logs.disk_min_free is
// omitted: room for the archive WAL, a compaction and a few busy runs on the
// small servers this daemon is tuned for.
const DefaultDiskMinFreeMiB = 512

func mebibytes(v int) int64 {
	if v <= 0 {
		return 0
	}
	if int64(v) > math.MaxInt64>>20 {
		return math.MaxInt64
	}
	return int64(v) << 20
}

// DiskBudgetBytes converts DiskBudget to bytes; 0 means no byte budget.
func (l Logs) DiskBudgetBytes() int64 { return mebibytes(l.DiskBudget) }

// DiskMinFreeBytes converts DiskMinFree to bytes: the default when omitted, 0
// when the headroom rule is disabled.
func (l Logs) DiskMinFreeBytes() int64 {
	if l.DiskMinFree == nil {
		return mebibytes(DefaultDiskMinFreeMiB)
	}
	return mebibytes(*l.DiskMinFree)
}

// QuarantineMaxBytes converts QuarantineMaxSize to bytes; 0 means no cap.
func (l Logs) QuarantineMaxBytes() int64 { return mebibytes(l.QuarantineMaxSize) }

// QuarantineKeepDuration converts QuarantineKeepFor to a duration; 0 keeps
// quarantined data regardless of age.
func (l Logs) QuarantineKeepDuration() time.Duration {
	return time.Duration(max(l.QuarantineKeepFor, 0)) * 24 * time.Hour
}

// Reads bounds expensive diagnostic reads (JSON log pages, raw download pages
// and run metrics) so rare viewers cannot compete with job execution. Requests
// beyond the limits wait briefly, then receive HTTP 503 with Retry-After. A zero
// value selects the default. Requires a daemon restart.
type Reads struct {
	// Slots is how many expensive reads may run at once.
	Slots int `toml:"slots" json:"slots"`
	// Budget is measured in MiB: the summed estimated working set of the reads
	// running at once (a log page is estimated at 4 MiB, metrics at 8 MiB).
	Budget int `toml:"budget" json:"budget"`
	// WorkTimeout is measured in seconds: how long one request's read or
	// aggregation may run, separate from the socket write deadline.
	WorkTimeout int `toml:"work_timeout" json:"work_timeout"`
}

// DefinitionInput is the decoded form of a definition supplied through TOML or
// the JSON API. Timeout and Retries shadow the embedded runtime fields with
// pointers so an omitted key (inherit the defaults) is distinguishable from an
// explicit zero (no timeout / no retries). Resolve normalizes it back into the
// runtime model.Definition; the pointers only matter while defaults are merged.
// It lives here rather than in model so generated web types stay unchanged.
type DefinitionInput struct {
	model.Definition
	Timeout *int `json:"timeout,omitempty" toml:"timeout"`
	Retries *int `json:"retries,omitempty" toml:"retries"`
}

// Resolve returns the runtime definition carrying any explicitly supplied
// values. Callers that merge defaults must also consult the pointers.
func (in DefinitionInput) Resolve() model.Definition {
	d := in.Definition
	if in.Timeout != nil {
		d.Timeout = *in.Timeout
	}
	if in.Retries != nil {
		d.Retries = *in.Retries
	}
	return d
}

type importBundle struct {
	Defaults model.Definition  `toml:"defaults"`
	Jobs     []DefinitionInput `toml:"job"`
	Workers  []DefinitionInput `toml:"worker"`
}

// explicit records which numeric settings were supplied by the user, so an
// explicit zero (no timeout, no retries) overrides a nonzero default instead
// of being treated as omitted.
type explicit struct{ timeout, retries bool }

func inputExplicit(in DefinitionInput) explicit {
	return explicit{timeout: in.Timeout != nil, retries: in.Retries != nil}
}

// presenceFile re-reads the definition tables of a config file leniently to
// learn which timeout/retries keys were present, indexed like Config's slices.
type presenceFile struct {
	Init    []numericPresence `toml:"init"`
	Jobs    []numericPresence `toml:"job"`
	Workers []numericPresence `toml:"worker"`
}

type numericPresence struct {
	Timeout *int `toml:"timeout"`
	Retries *int `toml:"retries"`
}

func presenceAt(list []numericPresence, i int) explicit {
	if i >= len(list) {
		return explicit{}
	}
	return explicit{timeout: list[i].Timeout != nil, retries: list[i].Retries != nil}
}

// MaxDBMaxSizeMiB is the largest accepted logs.db_max_size (1 PiB), far above
// any real disk yet small enough that the MiB-to-bytes shift cannot overflow.
const MaxDBMaxSizeMiB = 1 << 30

// MaxSizeBytes converts DBMaxSize to bytes. Out-of-range values saturate
// instead of wrapping into a negative or tiny budget; 0 disables the budget.
func (l Logs) MaxSizeBytes() int64 {
	if l.DBMaxSize <= 0 {
		return 0
	}
	if int64(l.DBMaxSize) > math.MaxInt64>>20 {
		return math.MaxInt64
	}
	return int64(l.DBMaxSize) << 20
}

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,99}$`)
var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

func Load(path string) (*Config, error) {
	var cfg Config
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := decode(path, raw, &cfg); err != nil {
		return nil, err
	}
	var present presenceFile
	if err := toml.Unmarshal(raw, &present); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	applyConfigDefaults(&cfg)
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	for i := range cfg.Init {
		if cfg.Init[i].Schedule != "" {
			return nil, fmt.Errorf("init %s cannot have schedule", cfg.Init[i].Name)
		}
		if cfg.Init[i].Retries != 0 {
			return nil, fmt.Errorf("init %s cannot have retries", cfg.Init[i].Name)
		}
		cfg.Init[i].Kind, cfg.Init[i].Source, cfg.Init[i].RunOnStart = model.KindJob, "config", true
		applyDefinitionDefaults(&cfg.Init[i], cfg.Defaults, presenceAt(present.Init, i))
		cfg.Init[i].Retries = 0
	}
	for i := range cfg.Jobs {
		if cfg.Jobs[i].RunOnStart {
			return nil, fmt.Errorf("job %s: use [[init]] for startup tasks", cfg.Jobs[i].Name)
		}
		if cfg.Jobs[i].Schedule == "" {
			return nil, fmt.Errorf("job %s: schedule is required for config-owned jobs", cfg.Jobs[i].Name)
		}
		cfg.Jobs[i].Kind, cfg.Jobs[i].Source = model.KindJob, "config"
		applyDefinitionDefaults(&cfg.Jobs[i], cfg.Defaults, presenceAt(present.Jobs, i))
	}
	for i := range cfg.Workers {
		cfg.Workers[i].Kind, cfg.Workers[i].Source = model.KindWorker, "config"
		applyDefinitionDefaults(&cfg.Workers[i], cfg.Defaults, presenceAt(present.Workers, i))
	}
	defs := cfg.Definitions()
	if err := validateDefinitions(defs, cfg.Scheduler.Timezone); err != nil {
		return nil, fmt.Errorf("config definitions: %w", err)
	}
	copy(cfg.Init, defs)
	copy(cfg.Jobs, defs[len(cfg.Init):])
	copy(cfg.Workers, defs[len(cfg.Init)+len(cfg.Jobs):])
	return &cfg, nil
}

// EffectiveJobDefaults returns the [defaults] block for definitions created at
// runtime (API saves and imports), with the timezone resolved the way config
// definitions resolve it: [defaults].timezone, else scheduler.timezone, else
// UTC. A definition's own timezone still wins.
func (c *Config) EffectiveJobDefaults() model.Definition {
	d := c.Defaults
	d.Timezone = cmp.Or(d.Timezone, c.Scheduler.Timezone, "UTC")
	return d
}

func (c *Config) Definitions() []model.Definition {
	defs := make([]model.Definition, 0, len(c.Init)+len(c.Jobs)+len(c.Workers))
	defs = append(defs, c.Init...)
	defs = append(defs, c.Jobs...)
	defs = append(defs, c.Workers...)
	for i := range defs {
		defs[i] = defs[i].Clone()
	}
	return defs
}

func ParseImport(content []byte, jobDefaults ...model.Definition) ([]model.Definition, error) {
	var part importBundle
	dec := toml.NewDecoder(strings.NewReader(string(content)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&part); err != nil {
		return nil, err
	}
	cfg := Config{Scheduler: Scheduler{Timezone: "UTC"}, Logs: Logs{Backend: "file"}}
	applyConfigDefaults(&cfg)
	definitions := make([]model.Definition, 0, len(part.Jobs)+len(part.Workers))
	for _, in := range part.Jobs {
		d, ex := in.Resolve(), inputExplicit(in)
		d.Kind = model.KindJob
		if len(jobDefaults) > 0 {
			mergeDefinitionDefaults(&d, part.Defaults, ex)
			applyDefinitionDefaults(&d, jobDefaults[0], ex)
		} else {
			applyDefinitionDefaults(&d, part.Defaults, ex)
		}
		definitions = append(definitions, d)
	}
	for _, in := range part.Workers {
		d, ex := in.Resolve(), inputExplicit(in)
		d.Kind = model.KindWorker
		if len(jobDefaults) > 0 {
			mergeDefinitionDefaults(&d, part.Defaults, ex)
			applyDefinitionDefaults(&d, jobDefaults[0], ex)
		} else {
			applyDefinitionDefaults(&d, part.Defaults, ex)
		}
		definitions = append(definitions, d)
	}
	if err := validateDefinitions(definitions, cfg.Scheduler.Timezone); err != nil {
		return nil, err
	}
	return definitions, nil
}

func decode(path string, b []byte, dst any) error {
	dec := toml.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func applyConfigDefaults(c *Config) {
	if c.Server.Bind == "" {
		c.Server.Bind = "127.0.0.1:7423"
	}
	if c.Scheduler.Timezone == "" {
		c.Scheduler.Timezone = "UTC"
	}
	if c.Scheduler.MaxConcurrentRuns == 0 {
		c.Scheduler.MaxConcurrentRuns = 32
	}
	if c.Queue.MaxItems == 0 {
		c.Queue.MaxItems = 100
	}
	if c.Queue.MaxPerJob == 0 {
		c.Queue.MaxPerJob = min(25, c.Queue.MaxItems)
	}
	if c.Queue.MaxBytes == 0 {
		c.Queue.MaxBytes = 256
	}
	if c.Queue.MaxAge == 0 {
		c.Queue.MaxAge = 900
	}
	if c.Queue.DrainRate == 0 {
		c.Queue.DrainRate = 5
	}
	if c.Queue.MaxPendingRetries == 0 {
		c.Queue.MaxPendingRetries = 500
	}
	if c.Storage.KeepRunsDefault == 0 {
		c.Storage.KeepRunsDefault = 10000
	}
	if c.Storage.AuditKeep == 0 {
		c.Storage.AuditKeep = 10000
	}
	if c.Storage.KeepForDefault == 0 {
		c.Storage.KeepForDefault = 7
	}
	if c.Logs.Backend == "" {
		c.Logs.Backend = "file"
	}
	if c.Logs.MaxLine == 0 {
		c.Logs.MaxLine = 256
	}
	if c.Logs.WorkerFlushInterval == 0 {
		c.Logs.WorkerFlushInterval = 15
	}
	if c.Logs.DBKeepFor == 0 {
		c.Logs.DBKeepFor = 30
	}
	if c.Logs.DBPruneAt == "" {
		c.Logs.DBPruneAt = "03:30"
	}
	if c.Logs.Durability == "" {
		c.Logs.Durability = "batch"
	}
	if c.Logs.SyncInterval == 0 {
		c.Logs.SyncInterval = 2000
	}
	if c.Logs.SyncMaxDirty == 0 {
		c.Logs.SyncMaxDirty = 1024
	}
	if c.Logs.DiskMinFree == nil {
		defaultMinFree := DefaultDiskMinFreeMiB
		c.Logs.DiskMinFree = &defaultMinFree
	}
	if c.Reads.Slots == 0 {
		c.Reads.Slots = 4
	}
	if c.Reads.Budget == 0 {
		c.Reads.Budget = 32
	}
	if c.Reads.WorkTimeout == 0 {
		c.Reads.WorkTimeout = 20
	}
	if c.Storage.Synchronous == "" {
		c.Storage.Synchronous = "full"
	}
}
func applyDefinitionDefaults(d *model.Definition, defaults model.Definition, ex explicit) {
	mergeDefinitionDefaults(d, defaults, ex)
	// Built-in defaults apply last.
	d.Shell = cmp.Or(d.Shell, "/bin/sh")
	d.CatchUp = cmp.Or(d.CatchUp, "none")
	d.OnOverlap = cmp.Or(d.OnOverlap, "skip")
	if d.Kind == model.KindJob {
		d.RetryDelay = cmp.Or(d.RetryDelay, 5)
	}
	d.EnvBase = cmp.Or(d.EnvBase, "clean")
	d.Grace = cmp.Or(d.Grace, 10)
	d.StopSignal = cmp.Or(d.StopSignal, "SIGTERM")
	d.Restart = cmp.Or(d.Restart, "always")
	d.RestartDelay = cmp.Or(d.RestartDelay, 5)
	d.HealthyAfter = cmp.Or(d.HealthyAfter, 30)
	d.LogOnFull = cmp.Or(d.LogOnFull, "drop_old")
	if len(d.SuccessCodes) == 0 {
		d.SuccessCodes = []int{0}
	}
	d.MaxRestartAttempts = cmp.Or(d.MaxRestartAttempts, 5)
}

// mergeDefinitionDefaults fills omitted fields without applying built-in values.
// Fields marked in ex were supplied explicitly, so a zero value is kept.
func mergeDefinitionDefaults(d *model.Definition, defaults model.Definition, ex explicit) {
	defaults = defaults.Clone()
	d.Shell = cmp.Or(d.Shell, defaults.Shell)
	d.Timezone = cmp.Or(d.Timezone, defaults.Timezone)
	d.CatchUp = cmp.Or(d.CatchUp, defaults.CatchUp)
	d.OnOverlap = cmp.Or(d.OnOverlap, defaults.OnOverlap)
	if d.Kind == model.KindJob {
		if !ex.retries {
			d.Retries = cmp.Or(d.Retries, defaults.Retries)
		}
		d.RetryDelay = cmp.Or(d.RetryDelay, defaults.RetryDelay)
		d.OnHistoryUnavailable = cmp.Or(d.OnHistoryUnavailable, defaults.OnHistoryUnavailable)
	}
	d.RunAs = cmp.Or(d.RunAs, defaults.RunAs)
	d.WorkingDir = cmp.Or(d.WorkingDir, defaults.WorkingDir)
	d.EnvBase = cmp.Or(d.EnvBase, defaults.EnvBase)
	if d.Env == nil {
		d.Env = defaults.Env
	}
	if d.SecretEnv == nil {
		d.SecretEnv = defaults.SecretEnv
	}
	d.EnvFile = cmp.Or(d.EnvFile, defaults.EnvFile)
	if !ex.timeout {
		d.Timeout = cmp.Or(d.Timeout, defaults.Timeout)
	}
	d.Grace = cmp.Or(d.Grace, defaults.Grace)
	d.StopSignal = cmp.Or(d.StopSignal, defaults.StopSignal)
	if d.SuccessCodes == nil {
		d.SuccessCodes = defaults.SuccessCodes
	}
	d.KeepRuns = cmp.Or(d.KeepRuns, defaults.KeepRuns)
	d.KeepFor = cmp.Or(d.KeepFor, defaults.KeepFor)
	d.LogMax = cmp.Or(d.LogMax, defaults.LogMax)
	d.LogOnFull = cmp.Or(d.LogOnFull, defaults.LogOnFull)
	if d.Labels == nil {
		d.Labels = defaults.Labels
	}
	if d.Alerts == nil {
		d.Alerts = defaults.Alerts
	}
	if d.Enabled == nil {
		d.Enabled = defaults.Enabled
	}
	if d.Kind == model.KindWorker {
		if d.Autostart == nil {
			d.Autostart = defaults.Autostart
		}
		d.Restart = cmp.Or(d.Restart, defaults.Restart)
		d.RestartDelay = cmp.Or(d.RestartDelay, defaults.RestartDelay)
		d.HealthyAfter = cmp.Or(d.HealthyAfter, defaults.HealthyAfter)
		d.MaxRestartAttempts = cmp.Or(d.MaxRestartAttempts, defaults.MaxRestartAttempts)
		d.RestartBackoffMax = cmp.Or(d.RestartBackoffMax, defaults.RestartBackoffMax)
	}
}

func validateConfig(c *Config) error {
	if err := trustedpath.Validate(c.Scheduler.TrustedPath); err != nil {
		return fmt.Errorf("scheduler.trusted_path: %w", err)
	}
	if !c.Server.TCPOn() && !c.Server.UnixOn() {
		return errors.New("server: tcp_enabled and unix_socket cannot both be false")
	}
	if c.Server.TCPOn() {
		host, portStr, err := net.SplitHostPort(c.Server.Bind)
		if err != nil {
			return fmt.Errorf("server.bind: %w", err)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("server.bind: invalid port %q (must be 1-65535)", portStr)
		}
		ip := net.ParseIP(host)
		if !c.Server.AllowInsecureRemote && host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return errors.New("server.bind: non-loopback plaintext HTTP requires allow_insecure_remote=true")
		}
	}
	if c.Scheduler.MaxConcurrentRuns < 1 || c.Scheduler.MaxConcurrentRuns > 1024 {
		return errors.New("scheduler.max_concurrent_runs: must be between 1 and 1024")
	}
	if c.Scheduler.ShutdownGrace < 0 || c.Scheduler.ShutdownGrace > 3600 {
		return errors.New("scheduler.shutdown_grace: must be between 0 and 3600")
	}
	if c.Queue.MaxItems < 1 || c.Queue.MaxItems > 10000 {
		return errors.New("queue.max_items: must be between 1 and 10000")
	}
	if c.Queue.MaxPerJob < 1 || c.Queue.MaxPerJob > c.Queue.MaxItems {
		return errors.New("queue.max_per_job: must be between 1 and queue.max_items")
	}
	if c.Queue.MaxBytes < 1 || c.Queue.MaxBytes > 65536 {
		return errors.New("queue.max_bytes: must be between 1 and 65536 KiB")
	}
	if c.Queue.MaxAge < 1 || c.Queue.MaxAge > 7*24*3600 {
		return errors.New("queue.max_age: must be between 1 and 604800 seconds")
	}
	if c.Queue.DrainRate < 1 || c.Queue.DrainRate > 1000 {
		return errors.New("queue.drain_rate: must be between 1 and 1000 per second")
	}
	if c.Queue.MaxPendingRetries < 1 || c.Queue.MaxPendingRetries > 100000 {
		return errors.New("queue.max_pending_retries: must be between 1 and 100000")
	}
	if c.Storage.KeepRunsDefault < 1 || c.Storage.AuditKeep < 1 {
		return errors.New("storage retention counts must be positive")
	}
	if c.Storage.KeepForDefault < 1 {
		return errors.New("storage.keep_for_default: must be a positive number of days")
	}
	if err := validateDuration("storage.keep_for_default", c.Storage.KeepForDefault, 24*time.Hour); err != nil {
		return err
	}
	if _, err := time.LoadLocation(c.Scheduler.Timezone); err != nil {
		return fmt.Errorf("scheduler.timezone: %w", err)
	}
	if c.Logs.Backend != "file" {
		return errors.New("logs.backend: only file is supported in v0.1")
	}
	if c.Logs.MaxLine < 1 || c.Logs.MaxLine > 16<<10 {
		return errors.New("logs.max_line: must be between 1 and 16384 KiB")
	}
	if c.Logs.WorkerFlushInterval < 1 {
		return errors.New("logs.worker_flush_interval: must be a positive number of minutes")
	}
	if err := validateDuration("logs.worker_flush_interval", c.Logs.WorkerFlushInterval, time.Minute); err != nil {
		return err
	}
	if c.Logs.DBKeepFor < 1 {
		return errors.New("logs.db_keep_for: must be a positive number of days")
	}
	if err := validateDuration("logs.db_keep_for", c.Logs.DBKeepFor, 24*time.Hour); err != nil {
		return err
	}
	if err := ValidateClock(c.Logs.DBPruneAt); err != nil {
		return fmt.Errorf("logs.db_prune_at: %w", err)
	}
	if c.Logs.DBMaxSize < 0 || int64(c.Logs.DBMaxSize) > MaxDBMaxSizeMiB {
		return fmt.Errorf("logs.db_max_size: must be zero (no size budget) or between 1 and %d MiB", MaxDBMaxSizeMiB)
	}
	if c.Logs.Durability != "batch" && c.Logs.Durability != "frame" {
		return errors.New(`logs.durability: must be "batch" or "frame"`)
	}
	if c.Logs.SyncInterval < 100 || c.Logs.SyncInterval > 60000 {
		return errors.New("logs.sync_interval: must be between 100 and 60000 milliseconds")
	}
	if c.Logs.SyncMaxDirty < 1 || c.Logs.SyncMaxDirty > 65536 {
		return errors.New("logs.sync_max_dirty: must be between 1 and 65536 KiB")
	}
	for _, limit := range []struct {
		name  string
		value int
	}{{"logs.disk_budget", c.Logs.DiskBudget}, {"logs.quarantine_max_size", c.Logs.QuarantineMaxSize}} {
		if limit.value < 0 || int64(limit.value) > MaxDBMaxSizeMiB {
			return fmt.Errorf("%s: must be zero (disabled) or between 1 and %d MiB", limit.name, MaxDBMaxSizeMiB)
		}
	}
	if c.Logs.DiskMinFree != nil && (*c.Logs.DiskMinFree < 0 || int64(*c.Logs.DiskMinFree) > MaxDBMaxSizeMiB) {
		return fmt.Errorf("logs.disk_min_free: must be zero (disabled) or between 1 and %d MiB", MaxDBMaxSizeMiB)
	}
	if c.Logs.QuarantineKeepFor < 0 {
		return errors.New("logs.quarantine_keep_for: must be zero (keep forever) or a positive number of days")
	}
	if err := validateDuration("logs.quarantine_keep_for", c.Logs.QuarantineKeepFor, 24*time.Hour); err != nil {
		return err
	}
	if c.Reads.Slots < 1 || c.Reads.Slots > 64 {
		return errors.New("reads.slots: must be between 1 and 64")
	}
	if c.Reads.Budget < 8 || c.Reads.Budget > 4096 {
		return errors.New("reads.budget: must be between 8 and 4096 MiB")
	}
	if c.Reads.WorkTimeout < 1 || c.Reads.WorkTimeout > 300 {
		return errors.New("reads.work_timeout: must be between 1 and 300 seconds")
	}
	if c.Storage.Synchronous != "full" && c.Storage.Synchronous != "normal" {
		return errors.New(`storage.synchronous: must be "full" or "normal"`)
	}
	if c.Defaults.Name != "" || c.Defaults.Command != "" || len(c.Defaults.Argv) > 0 || c.Defaults.Schedule != "" ||
		c.Defaults.Autostart != nil || c.Defaults.Restart != "" || c.Defaults.RestartDelay != 0 ||
		c.Defaults.HealthyAfter != 0 || c.Defaults.MaxRestartAttempts != 0 || c.Defaults.RestartBackoffMax != 0 {
		return errors.New("defaults: only common job settings are allowed")
	}
	probe := model.Definition{Name: "defaults", Kind: model.KindJob, Command: "true"}
	applyDefinitionDefaults(&probe, c.Defaults, explicit{})
	if err := validateDefinitions([]model.Definition{probe}, c.Scheduler.Timezone); err != nil {
		return fmt.Errorf("defaults: %w", err)
	}
	return nil
}

// validateDuration checks before converting configuration units to nanoseconds.
// Multiplication of a time.Duration otherwise wraps without reporting an error.
func validateDuration(field string, value int, unit time.Duration) error {
	if int64(value) > int64((time.Duration(1<<63-1))/unit) {
		return fmt.Errorf("%s: duration exceeds supported range", field)
	}
	return nil
}

func validateDefinitions(definitions []model.Definition, schedulerTimezone string) error {
	seen := make(map[string]bool)
	for i := range definitions {
		d := &definitions[i]
		if !namePattern.MatchString(d.Name) {
			return fmt.Errorf("invalid definition name %q", d.Name)
		}
		if seen[d.Name] {
			return fmt.Errorf("duplicate definition %q", d.Name)
		}
		seen[d.Name] = true
		if d.Kind != model.KindJob && d.Kind != model.KindWorker {
			return fmt.Errorf("%s.kind must be job or worker", d.Name)
		}
		if (d.Command == "") == (len(d.Argv) == 0) {
			return fmt.Errorf("%s: exactly one of command or argv is required", d.Name)
		}
		if len(d.Argv) > 0 && d.Argv[0] == "" {
			return fmt.Errorf("%s.argv[0]: executable cannot be empty", d.Name)
		}
		for field, value := range map[string]int{"timeout": d.Timeout, "grace": d.Grace, "restart_delay": d.RestartDelay, "healthy_after": d.HealthyAfter} {
			if value < 0 || (field != "timeout" && value == 0) {
				return fmt.Errorf("%s.%s: must be positive seconds (timeout may be zero)", d.Name, field)
			}
			if err := validateDuration(d.Name+"."+field, value, time.Second); err != nil {
				return err
			}
		}
		if d.EnvBase != "clean" && d.EnvBase != "inherit" {
			return fmt.Errorf("%s.env_base must be clean or inherit", d.Name)
		}
		if d.Restart != "always" && d.Restart != "on-failure" && d.Restart != "never" {
			return fmt.Errorf("%s.restart must be always, on-failure, or never", d.Name)
		}
		if d.Retries < 0 || d.Retries > 1000 {
			return fmt.Errorf("%s.retries must be between 0 and 1000", d.Name)
		}
		if d.Kind == model.KindJob && (d.RetryDelay < 1 || d.RetryDelay > 86400) {
			return fmt.Errorf("%s.retry_delay must be between 1 and 86400 seconds", d.Name)
		}
		if d.Kind == model.KindWorker && d.Retries != 0 {
			return fmt.Errorf("worker %s cannot have retries", d.Name)
		}
		if d.Kind == model.KindWorker && d.RetryDelay != 0 {
			return fmt.Errorf("worker %s cannot have retry_delay", d.Name)
		}
		if d.MaxRestartAttempts < 1 || d.MaxRestartAttempts > 1000 {
			return fmt.Errorf("%s.max_restart_attempts must be between 1 and 1000", d.Name)
		}
		if d.RestartBackoffMax != 0 && (d.RestartBackoffMax < d.RestartDelay || d.RestartBackoffMax > 86400) {
			return fmt.Errorf("%s.restart_backoff_max must be 0 or between restart_delay and 86400 seconds", d.Name)
		}
		for _, code := range d.SuccessCodes {
			if code < 0 || code > 255 {
				return fmt.Errorf("%s.success_codes values must be between 0 and 255", d.Name)
			}
		}
		if d.KeepRuns < 0 {
			return fmt.Errorf("%s.keep_runs must be nonnegative", d.Name)
		}
		if d.Priority != 0 {
			return fmt.Errorf("%s.priority is not supported", d.Name)
		}
		if d.RunOnStart && (d.Source != "config" || d.Kind != model.KindJob || d.Schedule != "") {
			return fmt.Errorf("%s.run_on_start is not supported", d.Name)
		}
		if d.Kind == model.KindJob && d.Schedule != "" {
			if err := ValidateSchedule(d.Schedule); err != nil {
				return fmt.Errorf("%s.schedule: %w", d.Name, err)
			}
		}
		if d.Timezone == "" {
			d.Timezone = schedulerTimezone
		}
		if _, err := time.LoadLocation(d.Timezone); err != nil {
			return fmt.Errorf("%s.timezone: %w", d.Name, err)
		}
		if d.CatchUp != "none" && d.CatchUp != "latest" {
			return fmt.Errorf("%s.catch_up must be none or latest", d.Name)
		}
		if d.OnOverlap != "skip" && d.OnOverlap != "parallel" {
			return fmt.Errorf("%s.on_overlap must be skip or parallel", d.Name)
		}
		switch {
		case d.Kind == model.KindWorker && d.OnHistoryUnavailable != "":
			return fmt.Errorf("worker %s cannot have on_history_unavailable", d.Name)
		case d.OnHistoryUnavailable != "" && d.OnHistoryUnavailable != "run" && d.OnHistoryUnavailable != "skip":
			return fmt.Errorf("%s.on_history_unavailable must be run or skip", d.Name)
		}
		if d.LogOnFull != "drop_old" && d.LogOnFull != "drop_new" {
			return fmt.Errorf("%s.log_on_full must be drop_old or drop_new", d.Name)
		}
		if !validSignal(d.StopSignal) {
			return fmt.Errorf("%s.stop_signal must be one of INT, HUP, QUIT, USR1, USR2, TERM, KILL", d.Name)
		}
		if d.KeepFor < 0 {
			return fmt.Errorf("%s.keep_for must be a nonnegative number of days", d.Name)
		}
		if err := validateDuration(d.Name+".keep_for", d.KeepFor, 24*time.Hour); err != nil {
			return err
		}
		if d.LogMax < 0 || d.LogMax > 1<<20 {
			return fmt.Errorf("%s.log_max must be between 0 and 1048576 MiB (0 uses default)", d.Name)
		}
		if d.EnvFile != "" && !filepath.IsAbs(d.EnvFile) {
			return fmt.Errorf("%s.env_file must be an absolute path", d.Name)
		}
		for key := range d.Env {
			if !validEnvKey(key) {
				return fmt.Errorf("%s.env: invalid variable name %q", d.Name, key)
			}
		}
		for key, ref := range d.SecretEnv {
			if !validEnvKey(key) || !validSecretRef(ref) {
				return fmt.Errorf("%s.secret_env.%s must be env:NAME or file:/absolute/path", d.Name, key)
			}
		}
		if d.Kind == model.KindWorker && d.Schedule != "" {
			return fmt.Errorf("worker %s cannot have schedule", d.Name)
		}
		if err := validateRunAs(d.RunAs); err != nil {
			return fmt.Errorf("%s.run_as: %w", d.Name, err)
		}
	}
	return nil
}

// ValidateDefinitionInput normalizes a decoded API definition. An explicit
// timeout/retries of 0 overrides the defaults.
func ValidateDefinitionInput(in DefinitionInput, jobDefaults ...model.Definition) (model.Definition, error) {
	d := in.Resolve()
	err := validateDefinition(&d, inputExplicit(in), jobDefaults)
	return d, err
}

// EditableInput returns the form of d to hand back to API clients. It spells
// out timeout/retries whenever zero would otherwise be re-read as "inherit the
// nonzero default", so a GET followed by a PUT preserves the definition.
func EditableInput(d model.Definition, jobDefaults ...model.Definition) DefinitionInput {
	in := DefinitionInput{Definition: d}
	var defaults model.Definition
	if len(jobDefaults) > 0 {
		defaults = jobDefaults[0]
	}
	if d.Timeout != 0 || defaults.Timeout != 0 {
		in.Timeout = &d.Timeout
	}
	if d.Kind == model.KindJob && (d.Retries != 0 || defaults.Retries != 0) {
		in.Retries = &d.Retries
	}
	in.Definition.Timeout, in.Definition.Retries = 0, 0
	return in
}

func validateDefinition(d *model.Definition, ex explicit, jobDefaults []model.Definition) error {
	if d.Kind == "" {
		d.Kind = model.KindJob
	}
	cfg := Config{Scheduler: Scheduler{Timezone: "UTC"}, Logs: Logs{Backend: "file"}}
	applyConfigDefaults(&cfg)
	defaults := model.Definition{}
	if len(jobDefaults) > 0 {
		defaults = jobDefaults[0]
	}
	applyDefinitionDefaults(d, defaults, ex)
	definitions := []model.Definition{*d}
	if err := validateDefinitions(definitions, cfg.Scheduler.Timezone); err != nil {
		return err
	}
	*d = definitions[0]
	return nil
}

var clockPattern = regexp.MustCompile(`^([01]\d|2[0-3]):[0-5]\d$`)

// validSignal reports whether stop_signal names a signal the executor can
// send. Values may omit the SIG prefix.
func validSignal(v string) bool {
	switch strings.TrimPrefix(v, "SIG") {
	case "INT", "HUP", "QUIT", "USR1", "USR2", "TERM", "KILL":
		return true
	}
	return false
}

// ValidateClock accepts a daily local time of the form "HH:MM" (24h).
func ValidateClock(value string) error {
	if !clockPattern.MatchString(value) {
		return errors.New("must be HH:MM (00:00-23:59)")
	}
	return nil
}

func ValidateSchedule(value string) error {
	if rest, ok := strings.CutPrefix(value, "@every "); ok {
		d, err := time.ParseDuration(rest)
		if err != nil {
			return err
		}
		if d < time.Second {
			return errors.New("minimum @every interval is 1s")
		}
		return nil
	}
	_, err := cronParser.Parse(value)
	return err
}
func validEnvKey(key string) bool {
	return key != "" && !strings.ContainsAny(key, "=\x00")
}

func validSecretRef(ref string) bool {
	if name, ok := strings.CutPrefix(ref, "env:"); ok {
		return validEnvKey(name)
	}
	path, ok := strings.CutPrefix(ref, "file:")
	return ok && filepath.IsAbs(path)
}

func validateRunAs(value string) error {
	return validateRunAsForEUID(value, os.Geteuid())
}

func validateRunAsForEUID(value string, euid int) error {
	if err := validateRunAsPrivilege(value, euid); err != nil {
		return err
	}
	if value == "" {
		return nil
	}
	name, group, hasGroup := strings.Cut(value, ":")
	if name == "" {
		return errors.New("user is required")
	}
	if _, err := strconv.Atoi(name); err == nil {
		if _, err = user.LookupId(name); err != nil {
			return err
		}
	} else if _, err := user.Lookup(name); err != nil {
		return err
	}
	if !hasGroup {
		return nil
	}
	if group == "" {
		return errors.New("group cannot be empty after ':'")
	}
	if _, err := user.LookupGroup(group); err != nil {
		if _, err = user.LookupGroupId(group); err != nil {
			return err
		}
	}
	return nil
}

func validateRunAsPrivilege(value string, euid int) error {
	if value != "" && euid != 0 {
		return errors.New("requires a root daemon")
	}
	return nil
}

func Canonical(d model.Definition) ([]byte, string, error) {
	d.ID, d.Revision = 0, 0
	b, err := json.Marshal(d)
	if err != nil {
		return nil, "", err
	}
	h := sha256.Sum256(b)
	return b, hex.EncodeToString(h[:]), nil
}
