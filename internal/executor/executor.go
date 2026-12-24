package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"uuid"

	"github.com/khanhicetea/minicrond/internal/fault"
	"github.com/khanhicetea/minicrond/internal/logstore"
	"github.com/khanhicetea/minicrond/internal/model"
	"github.com/khanhicetea/minicrond/internal/store"
	"github.com/khanhicetea/minicrond/internal/trustedpath"
)

// Options configures the execution service.
type Options struct {
	// TrustedPath optionally replaces legacy /usr/bin:/bin lookup. Paths are
	// administrator-controlled and revalidated at spawn time.
	TrustedPath []string
	// MaxConcurrentRuns bounds simultaneously running jobs. Workers are not
	// counted against this limit (they have their own capacity story).
	MaxConcurrentRuns int
	// ShutdownGrace, when positive, caps each run's grace at shutdown.
	ShutdownGrace time.Duration
	// MaxLineBytes is the global logs.max_line cap applied to every run's
	// single-line truncation. Defaults to 256 KiB when zero.
	MaxLineBytes int64
	// OnFinished is called after a terminal run transition is persisted.
	// Implementations should return quickly and do slow work asynchronously.
	OnFinished func(model.Run, model.Definition)
	// OnRunStored is called by the background history writer after it stores
	// the row of a run that was admitted without one (ADR-16). It runs on that
	// writer's goroutine and must stay short and bounded.
	OnRunStored func(runID string)
	// Queue bounds the durable execution queue and the pending-retry and
	// finalizer budgets (ADR-9). Zero values select the defaults.
	Queue QueueOptions
}

type Service struct {
	store       *store.Store
	logs        *logstore.Store
	bootID      string
	capacity    chan struct{}
	maxLine     int
	trustedPath []string
	onFinished  func(model.Run, model.Definition)
	onRunStored func(string)
	// shutdownGrace caps each run's grace when it is stopped by Shutdown
	// (nanoseconds; 0 = no cap). Updated by reload.
	shutdownGrace atomic.Int64
	// admission serializes overlap/capacity decisions between triggers. It is
	// held across storage and log setup, so shutdown and completion must never
	// wait for it; they use mu and closing instead. It is a one-slot semaphore
	// so waiting triggers can be released by their context or by shutdown.
	admission chan struct{}
	// stopping is closed by BeginShutdown to release triggers queued on admission.
	stopping chan struct{}
	// mu guards closing, active, byJob and finalizing.
	mu         sync.Mutex
	closing    bool
	active     map[string]*activeRun
	byJob      map[string]int
	finalizing map[string]*finalItem
	// admissions counts triggers past the closing check, so Shutdown can wait
	// (within its deadline) for setup that still uses the databases.
	admissions sync.WaitGroup
	// bg joins the single retry, finalizer and queue-drain goroutines. They are
	// started lazily under mu (never after closing) and stop with BeginShutdown;
	// retryDone closes once they have exited.
	bg        sync.WaitGroup
	retryDone chan struct{}
	// stopCtx ends with BeginShutdown; background loops use it for storage work.
	stopCtx    context.Context
	stopCancel context.CancelFunc
	queueOpt   QueueOptions
	queue      queueState
	retries    retryState
	finals     finalState
	// pipeHook, when set, replaces Writer.Pipe (tests only).
	pipeHook func(*logstore.Writer, logstore.Stream, io.Reader) error
	// finishHook, when set, replaces the terminal-state write (tests only).
	finishHook func(id string) error
	// sealHook, when set, replaces logs.Seal for the normal and start-error
	// completion paths (tests only).
	sealHook func(string) error
	// systemLog and systemWriteJoin override system-line writing and its join
	// bound (tests only).
	systemLog       func(*logstore.Writer, string, string)
	systemWriteJoin time.Duration
	// persistLag observes terminal-state persistence latency (diagnostics).
	persistLag persistLag
	// health tracks failing metadata writes on the execution path (ADR-16).
	health storageHealth
	// outcomes keeps the in-memory result of finished startup runs (workers and
	// [[init]] tasks) until their waiter takes it, so supervision never needs
	// the database to decide a restart. Guarded by mu; bounded by maxOutcomes.
	outcomes map[string]model.Run
}
type activeRun struct {
	cancel  context.CancelCauseFunc
	done    chan struct{}
	pgid    int
	force   chan struct{}
	forced  bool
	monitor ProcessTarget
	// unrecorded runs have no stored row and no deferred history (the
	// deferred-history budget was full); they execute without any metadata
	// writes. Set before execution starts.
	unrecorded bool
}

// maxOutcomes bounds startup-run outcomes nobody has taken yet (a waiter that
// was canceled). Each live worker leaves at most one.
const maxOutcomes = 1024

// startPersistTimeout bounds the running-state write that follows a spawn.
// It no longer delays timeout enforcement; it only bounds how long a stalled
// database keeps the run from being finalized.
const startPersistTimeout = 3 * time.Second

// forcedRunJoin bounds how long shutdown waits for runs to finish cleanup
// after its deadline has forced them to stop.
const forcedRunJoin = 3 * time.Second

var ErrStopped = errors.New("operator stop")
var ErrDisabled = errors.New("definition is disabled")
var ErrShutdown = errors.New("daemon shutdown")

// errCapacity defers a retry attempt that found the concurrency gate full.
// Recording it as skipped would silently end the job's retry budget.
var errCapacity = errors.New("concurrent run capacity is full")

// ErrQueueFull is returned to manual triggers when the execution queue refuses
// another item (a queue.* limit is reached). ErrQueueUnavailable means the queue
// could not be persisted; nothing was queued.
var ErrQueueFull = errors.New("execution queue is full")
var ErrQueueUnavailable = errors.New("execution queue is unavailable")
var lookupCurrentUser = user.Current

func New(st *store.Store, logs *logstore.Store, opt Options) *Service {
	if opt.MaxConcurrentRuns <= 0 {
		opt.MaxConcurrentRuns = 32
	}
	if opt.MaxLineBytes <= 0 {
		opt.MaxLineBytes = 256 << 10
	}
	bootID := kernelBootID()
	if bootID == "" {
		bootID = uuid.NewV7().String()
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	s := &Service{store: st, logs: logs, bootID: bootID, capacity: make(chan struct{}, opt.MaxConcurrentRuns), maxLine: int(opt.MaxLineBytes), onFinished: opt.OnFinished, onRunStored: opt.OnRunStored, trustedPath: slices.Clone(opt.TrustedPath), active: make(map[string]*activeRun), byJob: make(map[string]int), admission: make(chan struct{}, 1), stopping: make(chan struct{}), finalizing: make(map[string]*finalItem), outcomes: make(map[string]model.Run), retryDone: make(chan struct{}), stopCtx: stopCtx, stopCancel: stopCancel, queueOpt: opt.Queue.withDefaults()}
	s.SetShutdownGrace(opt.ShutdownGrace)
	s.queue.wake = make(chan struct{}, 1)
	s.retries.wake = make(chan struct{}, 1)
	s.finals.wake = make(chan struct{}, 1)
	return s
}
func (s *Service) Active(job string) int { s.mu.Lock(); defer s.mu.Unlock(); return s.byJob[job] }

// Finalizing reports whether a background finalizer is still trying to persist
// the terminal state of a run whose process has already stopped.
func (s *Service) Finalizing(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.finalizing[id]
	return ok
}

// RowPending reports whether run id was admitted without a stored row and the
// background history writer has not stored it yet. The writer clears this
// before it calls Options.OnRunStored.
func (s *Service) RowPending(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.finalizing[id]
	return ok && it.create
}

// beginAdmission registers a trigger with shutdown. It fails once shutdown
// has begun; otherwise the caller must call endAdmission.
func (s *Service) beginAdmission() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.admissions.Add(1)
	return true
}

// acquireAdmission takes the admission slot, giving up when ctx ends or
// shutdown begins. A free slot is taken without consulting either.
func (s *Service) acquireAdmission(ctx context.Context) error {
	select {
	case s.admission <- struct{}{}:
		return nil
	default:
	}
	select {
	case s.admission <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stopping:
		return ErrShutdown
	}
}

func (s *Service) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// Wait closes after process cleanup, log finalization, and terminal-state
// persistence have been attempted. Persistence failures are logged; callers
// must read the stored state. It returns nil for unknown or finished runs.
func (s *Service) Wait(id string) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.active[id]; a != nil {
		return a.done
	}
	return nil
}

type IdempotencyRequest struct {
	Principal, Operation, Key, RequestHash string
}

func (s *Service) Trigger(ctx context.Context, d model.Definition, hash, trigger string, scheduled *time.Time) (model.Run, error) {
	r, _, err := s.trigger(ctx, d, hash, trigger, scheduled, nil, 1, "")
	return r, err
}

func (s *Service) TriggerIdempotent(ctx context.Context, d model.Definition, hash, trigger string, scheduled *time.Time, idem IdempotencyRequest) (model.Run, bool, error) {
	return s.trigger(ctx, d, hash, trigger, scheduled, &idem, 1, "")
}

func (s *Service) trigger(ctx context.Context, d model.Definition, hash, trigger string, scheduled *time.Time, idem *IdempotencyRequest, attempt int, parent string) (model.Run, bool, error) {
	if !s.beginAdmission() {
		return model.Run{}, false, ErrShutdown
	}
	defer s.admissions.Done()
	if err := s.acquireAdmission(ctx); err != nil {
		return model.Run{}, false, err
	}
	var failedStart *model.Run
	defer func() {
		<-s.admission
		if failedStart != nil {
			s.notifyFinished(*failedStart, d)
			s.scheduleRetry(*failedStart, d)
		}
	}()
	// Re-check after the wait: a trigger queued behind a slow one must not
	// create a run row (or consume an idempotency key or scheduled occurrence)
	// once shutdown has begun. Only a trigger already past this point can still
	// be refused at registration, which leaves a failed/start_error row.
	if s.isClosing() {
		return model.Run{}, false, ErrShutdown
	}
	if err := ctx.Err(); err != nil {
		return model.Run{}, false, err
	}
	if !d.IsEnabled() {
		return model.Run{}, false, fmt.Errorf("definition %s: %w", d.Name, ErrDisabled)
	}
	if d.Kind == model.KindJob && d.OnOverlap == "skip" && s.Active(d.Name) > 0 {
		return s.recordSkipped(ctx, d, hash, trigger, scheduled, idem, attempt, parent, "overlap_skip")
	}
	if d.Kind == model.KindJob {
		// The queue needs the database. While metadata storage is failing a
		// trigger that needs no durable admission takes a free slot directly
		// and its history is deferred (ADR-16, ADR-25): queued items cannot be
		// started anyway, so waiting behind them would stop every job.
		degraded := s.health.down.Load() && (idem == nil || idem.Key == "")
		// Newer work never overtakes queued work: while the queue is
		// non-empty a queueable trigger joins it even if a slot is free.
		if s.queueable(trigger) && s.queue.depth.Load() > 0 && !degraded {
			return s.enqueue(ctx, d, hash, trigger, scheduled, idem, attempt, parent)
		}
		select {
		case s.capacity <- struct{}{}:
		default:
			// With history already waiting the enqueue is not tried at all,
			// like admitRow; otherwise it is the probe that notices recovery.
			if s.queueable(trigger) && degraded && s.historyPending() {
				s.queue.unavailable.Add(1)
				if trigger == "retry" {
					return model.Run{}, false, errCapacity
				}
				return model.Run{}, false, fmt.Errorf("%w: metadata storage is failing", ErrQueueUnavailable)
			}
			if s.queueable(trigger) {
				return s.enqueue(ctx, d, hash, trigger, scheduled, idem, attempt, parent)
			}
			if trigger == "retry" {
				return model.Run{}, false, errCapacity
			}
			return s.recordSkipped(ctx, d, hash, trigger, scheduled, idem, attempt, parent, "queue_full")
		}
	}
	capacityOwned := d.Kind == model.KindJob
	releaseCapacity := func() {
		if capacityOwned {
			s.releaseSlot()
			capacityOwned = false
		}
	}
	// Admission can be recovered by its caller; release its reservation
	// during unwinding until execution takes ownership.
	defer releaseCapacity()
	id := uuid.NewV7()
	r := model.Run{ID: id.String(), DefinitionID: d.ID, Job: d.Name, Kind: d.Kind, Revision: d.Revision, DefinitionHash: hash, Status: "pending", Trigger: trigger, Attempt: attempt, ParentRunID: parent, ScheduledFor: scheduled, BootID: s.bootID, QueuedAt: time.Now().UTC(), LogRef: "file:" + id.String()}
	if idem != nil && idem.Key != "" {
		existingID, err := s.store.AdmitIdempotentRun(ctx, r, idem.Principal, idem.Operation, idem.Key, idem.RequestHash)
		if err != nil {
			releaseCapacity()
			return r, false, err
		}
		if existingID != "" {
			releaseCapacity()
			existing, err := s.store.Run(ctx, existingID)
			return existing, true, err
		}
		capacityOwned = false // launch owns the slot from here, on every path.
		failedStart, err = s.launch(r, d, true)
		return r, false, err
	}
	recorded, err := s.admitRow(ctx, r, historySynced(d))
	if err != nil {
		releaseCapacity()
		if trigger == "schedule" && scheduled != nil {
			if existing, lookupErr := s.store.ScheduledRun(ctx, d.ID, *scheduled); lookupErr == nil {
				return existing, true, nil
			}
		}
		return r, false, err
	}
	if !recorded {
		if d.Kind == model.KindJob && d.OnHistoryUnavailable == "skip" {
			// The job opted out of running without a stored row: that row is
			// what stops a scheduled occurrence from running twice.
			releaseCapacity()
			return s.skipUnrecorded(r, d), false, nil
		}
		// ADR-16: the database cannot take the row now. Execute anyway and let
		// the background history writer insert it later.
		s.health.deferred.Add(1)
		if !s.spool(r, d, func(it *finalItem) { it.create = true }) {
			s.historyLost(r, "run row")
			capacityOwned = false
			failedStart, err = s.launch(r, d, false)
			return r, false, err
		}
	}
	capacityOwned = false // launch owns the slot from here, on every path.
	failedStart, err = s.launch(r, d, true)
	return r, false, err
}

// admitRow stores a new run row before execution. It reports recorded=false,
// without an error, when the database is unavailable (ADR-16): the caller then
// executes the run and defers its history. While storage is known to be
// failing and history is already waiting, it does not try the database at all,
// so a dead or locked disk adds no latency to launches.
//
// synced selects per-write FULL durability under deferred history sync (ADR-23);
// see historySynced.
func (s *Service) admitRow(ctx context.Context, r model.Run, synced bool) (recorded bool, err error) {
	if s.health.down.Load() && s.historyPending() {
		return false, ctx.Err()
	}
	wctx, cancel := context.WithTimeout(ctx, createRunTimeout)
	if synced {
		err = s.store.CreateRunSynced(wctx, r)
	} else {
		err = s.store.CreateRun(wctx, r)
	}
	cancel()
	switch {
	case err == nil:
		s.storageRecovered()
		return true, nil
	case storageUnavailable(ctx, err):
		s.storageFailed(err)
		return false, nil
	default:
		return false, err
	}
}

// historyPending reports whether the background history writer has work.
func (s *Service) historyPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.finalizing) > 0
}

// launch starts execution of a run whose row is already persisted as pending.
// For jobs it owns the capacity slot taken by the caller and releases it on
// every failure path; execute releases it after full cleanup otherwise. A
// non-nil failedStart means the run was finalized as failed/start_error and the
// caller should announce it (after releasing admission).
func (s *Service) launch(r model.Run, d model.Definition, recorded bool) (failedStart *model.Run, err error) {
	releaseCapacity := func() {
		if d.Kind == model.KindJob {
			s.releaseSlot()
		}
	}
	d = d.Clone()
	maxBytes := resolveLogMax(d.LogMax)
	writerOpt := logstore.WriterOptions{MaxBytes: maxBytes, MaxLine: s.maxLine, DropNew: d.LogOnFull == "drop_new"}
	writer, err := s.logs.Open(r.ID, d.Name, d.Kind, writerOpt)
	if err != nil {
		// ADR-8 2A / ADR-16: log storage trouble never prevents execution. The
		// run starts with output discarded; capture recovers on its own.
		logFailure("opening run logs failed; the run executes and its output is discarded until log storage recovers", err, "run", r.ID, "job", d.Name)
		writer = s.logs.OpenDegraded(r.ID, d.Name, d.Kind, writerOpt, err)
	}
	runCtx, cancel := context.WithCancelCause(context.Background())
	a := &activeRun{cancel: cancel, done: make(chan struct{}), force: make(chan struct{}), monitor: ProcessTarget{RunID: r.ID, Job: r.Job, Kind: r.Kind}, unrecorded: !recorded}
	// Register under mu: shutdown snapshots active under the same lock, so a
	// run is either joined by shutdown or refused here.
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		cancel(nil)
		if sealErr := s.logs.Seal(r.ID); sealErr != nil {
			logFailure("finalizing refused-run logs failed", sealErr, "run", r.ID)
		}
		// Not retried or announced: the daemon is stopping, and the run
		// never started.
		s.dropFinalizer(r.ID)
		if !recorded {
			releaseCapacity()
			return nil, ErrShutdown
		}
		if finishErr := s.finishRun(r.ID, historySynced(d), "failed", "start_error", nil, "", time.Now().UTC(), 0, false, nil); finishErr != nil {
			logFailure("persisting refused run failed; recovery will mark it interrupted", finishErr, "run", r.ID)
		}
		releaseCapacity()
		return nil, ErrShutdown
	}
	s.active[r.ID] = a
	s.byJob[d.Name]++
	s.mu.Unlock()
	go s.execute(runCtx, r.Clone(), d, writer, a)
	return nil, nil
}
func resolveLogMax(value int) int64 {
	if value == 0 {
		value = 100
	}
	return int64(value) << 20
}

// recordSkipped persists a declined trigger. reason distinguishes the job's
// own overlap policy from the daemon-wide concurrency limit.
func (s *Service) recordSkipped(ctx context.Context, d model.Definition, hash, trigger string, scheduled *time.Time, idem *IdempotencyRequest, attempt int, parent, reason string) (model.Run, bool, error) {
	id := uuid.NewV7()
	now := time.Now().UTC()
	r := model.Run{ID: id.String(), DefinitionID: d.ID, Job: d.Name, Kind: d.Kind, Revision: d.Revision, DefinitionHash: hash, Status: "skipped", EndReason: reason, Trigger: trigger, Attempt: attempt, ParentRunID: parent, ScheduledFor: scheduled, BootID: s.bootID, QueuedAt: now, EndedAt: &now}
	if idem != nil && idem.Key != "" {
		existingID, err := s.store.AdmitIdempotentRun(ctx, r, idem.Principal, idem.Operation, idem.Key, idem.RequestHash)
		if err != nil {
			return r, false, err
		}
		if existingID != "" {
			existing, err := s.store.Run(ctx, existingID)
			return existing, true, err
		}
		s.notifyFinished(r, d)
		return r, false, nil
	}
	recorded, err := s.admitRow(ctx, r, historySynced(d))
	if err != nil && trigger == "schedule" && scheduled != nil {
		if existing, lookupErr := s.store.ScheduledRun(ctx, d.ID, *scheduled); lookupErr == nil {
			return existing, true, nil
		}
	}
	if err == nil && !recorded {
		s.deferRecord(r, d)
	}
	if err == nil {
		s.notifyFinished(r, d)
	}
	return r, false, err
}

// skipUnrecorded declines a run of an on_history_unavailable = "skip" job whose
// pending row could not be stored. The row goes to the background history
// writer as pending and then skipped, so it is recorded once the database
// recovers, also when the failed insert did commit.
func (s *Service) skipUnrecorded(r model.Run, d model.Definition) model.Run {
	now := time.Now().UTC()
	slog.Error("run skipped: metadata storage is unavailable and the job sets on_history_unavailable = skip", "run", r.ID, "job", d.Name)
	s.health.deferred.Add(1)
	if !s.spool(r, d, func(it *finalItem) {
		it.create = true
		it.done = true
		it.t = terminal{status: "skipped", reason: "history_unavailable", ended: now}
	}) {
		s.historyLost(r, "skipped run row")
	}
	r.Status, r.EndReason, r.EndedAt = "skipped", "history_unavailable", &now
	s.notifyFinished(r, d)
	return r
}

// deferRecord hands an already terminal row (skipped, missed) to the
// background history writer because the database cannot take it now.
func (s *Service) deferRecord(r model.Run, d model.Definition) {
	s.health.deferred.Add(1)
	if !s.spool(r, d, func(it *finalItem) { it.create = true }) {
		s.historyLost(r, "run row")
	}
}
func (s *Service) RecordMissed(ctx context.Context, d model.Definition, hash string, count int, scheduled time.Time) (model.Run, error) {
	id := uuid.NewV7()
	now := time.Now().UTC()
	r := model.Run{ID: id.String(), DefinitionID: d.ID, Job: d.Name, Kind: d.Kind, Revision: d.Revision, DefinitionHash: hash, Status: "missed", EndReason: "crash_recovery", Trigger: "schedule", Attempt: 1, ScheduledFor: &scheduled, MissedCount: count, BootID: s.bootID, QueuedAt: now, EndedAt: &now}
	recorded, err := s.admitRow(ctx, r, historySynced(d))
	if err != nil {
		if existing, lookupErr := s.store.ScheduledRun(ctx, d.ID, scheduled); lookupErr == nil {
			return existing, nil
		}
	}
	if err == nil && !recorded {
		s.deferRecord(r, d)
	}
	if err == nil {
		s.notifyFinished(r, d)
	}
	return r, err
}
func (s *Service) execute(ctx context.Context, r model.Run, d model.Definition, w *logstore.Writer, a *activeRun) {
	defer func() {
		a.cancel(nil)
		s.mu.Lock()
		delete(s.active, r.ID)
		if s.byJob[d.Name] <= 1 {
			delete(s.byJob, d.Name)
		} else {
			s.byJob[d.Name]--
		}
		s.mu.Unlock()
		if d.Kind == model.KindJob {
			s.releaseSlot()
		}
		close(a.done)
	}()
	if err := fault.Call(func() error {
		s.executeRun(ctx, r, d, w, a)
		return nil
	}); err != nil {
		logFailure("run execution panicked", err, "run", r.ID, "job", d.Name)
		bytes, truncated := w.Stats()
		if closeErr := s.logs.Seal(r.ID); closeErr != nil {
			logFailure("finalizing panicked-run logs failed", closeErr, "run", r.ID)
		}
		s.complete(r, d, a, terminal{status: "failed", reason: "internal_error", ended: time.Now().UTC(), bytes: bytes, truncated: truncated})
	}
}

func (s *Service) executeRun(ctx context.Context, r model.Run, d model.Definition, w *logstore.Writer, a *activeRun) {
	cmd, identity, err := buildCommandWithTrustedPath(d, r, s.trustedPath)
	if err != nil {
		s.finishStartError(r, d, a, w, err)
		return
	}
	// Caller-owned pipes: cmd.Wait would close StdoutPipe read-ends while
	// the pumps are still draining (lost tail bytes + spurious "file already
	// closed" errors). We own the lifecycle: pumps drain to EOF, then we close.
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		s.finishStartError(r, d, a, w, err)
		return
	}
	defer closePipe(stdoutR)
	defer closePipe(stdoutW)
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		s.finishStartError(r, d, a, w, err)
		return
	}
	defer closePipe(stderrR)
	defer closePipe(stderrW)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	if err = cmd.Start(); err != nil {
		s.finishStartError(r, d, a, w, err)
		return
	}
	// The child owns its duplicates now; drop the parent's write ends so EOF
	// is reachable once every writer (including descendants) exits.
	closePipe(stdoutW)
	closePipe(stderrW)
	// The absolute runtime deadline begins at the successful spawn. Nothing
	// below may delay it: metadata and log I/O run off the select loop.
	timeout := time.Duration(d.Timeout) * time.Second
	var timer <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		timer = t.C
	}
	started := time.Now().UTC()
	// Capture identity before Wait can reap a fast-exiting child and remove
	// /proc/PID/stat. An exited child retains its procfs entry until reaped.
	startID := processIdentity(cmd.Process.Pid)
	wait := make(chan error, 1)
	watch := exitWatch(cmd.Process.Pid)
	go func() {
		if watch != nil {
			awaitExit(watch)
		}
		wait <- cmd.Wait()
	}()
	leaderDone := false
	// groupGone is set once the group was probed (and killed if needed) after
	// the pipes were drained, so the deferred cleanup does not probe it again.
	groupGone := false
	defer func() {
		// Recovery must clean up descendants even if the leader has exited.
		if !leaderDone || (!groupGone && groupAlive(cmd.Process.Pid)) {
			killGroup(cmd.Process.Pid, syscall.SIGKILL)
		}
		if !leaderDone {
			<-wait
		}
	}()
	pgid := cmd.Process.Pid
	s.mu.Lock()
	a.pgid = pgid
	a.monitor = ProcessTarget{RunID: r.ID, Job: r.Job, Kind: r.Kind, PID: pgid, StartID: startID}
	s.mu.Unlock()
	// Record the successful spawn independently of metadata persistence. Gate
	// both pumps on this attempt so the startup line precedes child output.
	// Supervision stays independent, and a stalled sink only holds the gate
	// for the bounded system-write budget (ordering is best-effort then).
	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		s.sysLog(w, r.ID, "process started as "+identity)
	}()
	pumpReady := make(chan struct{})
	pumps := make(chan error, 2)
	pumpsRemaining := 2
	defer func() {
		closePipe(stdoutR)
		closePipe(stderrR)
		for pumpsRemaining > 0 {
			<-pumps
			pumpsRemaining--
		}
	}()
	go func() {
		s.joinBounded(startDone, r.ID, "start-up system line before output")
		close(pumpReady)
		pumps <- fault.Call(func() error { return s.pipe(w, logstore.Stdout, stdoutR) })
	}()
	go func() {
		<-pumpReady
		pumps <- fault.Call(func() error { return s.pipe(w, logstore.Stderr, stderrR) })
	}()
	// Drain without waiting for StartRun: a slow database must not back up
	// a chatty child's pipes or delay timeout/stop enforcement.
	persisted := make(chan error, 1)
	go func() {
		info := startInfo{pid: cmd.Process.Pid, pgid: pgid, id: startID, at: started}
		persisted <- fault.Call(func() error { return s.persistStart(r, d, a, info) })
	}()
	persistedCh := (<-chan error)(persisted)
	var startErr error
	settlePersist := func(err error) {
		persistedCh = nil
		if err != nil {
			startErr = fmt.Errorf("persist running state: %w", err)
			return
		}
		r.PID, r.PGID, r.ProcessStartID, r.StartedAt = cmd.Process.Pid, pgid, startID, &started
	}
	var waitErr error
	var cause error
	// pumpFailed records a log pump error. ADR-8 2A: log capture trouble never
	// changes the execution result; it only marks the output incomplete.
	pumpFailed := false
	for !leaderDone {
		select {
		case waitErr = <-wait:
			leaderDone = true
		case err := <-persistedCh:
			settlePersist(err)
			if startErr != nil {
				killGroup(pgid, syscall.SIGKILL)
				waitErr = <-wait
				leaderDone = true
			}
		case pumpErr := <-pumps:
			pumpsRemaining--
			if pumpErr != nil && !errors.Is(pumpErr, os.ErrClosed) {
				pumpFailed = true
				logFailure("run log pump failed", pumpErr, "run", r.ID)
				waitErr = s.stopWithNote(w, r.ID, "log pump error; stopping process", pgid, d, wait, a.force)
				leaderDone = true
			}
		case <-timer:
			cause = context.DeadlineExceeded
			waitErr = s.stopWithNote(w, r.ID, "timeout reached, stopping", pgid, d, wait, a.force)
			leaderDone = true
		case <-ctx.Done():
			cause = context.Cause(ctx)
			stopDef := d
			if errors.Is(cause, ErrShutdown) {
				stopDef.Grace = s.shutdownGraceFor(d.Grace)
			}
			waitErr = s.stopWithNote(w, r.ID, "stop requested", pgid, stopDef, wait, a.force)
			leaderDone = true
		}
	}
	// The terminal transition must follow the running transition. The wait is
	// bounded by startPersistTimeout; the child is already gone.
	if persistedCh != nil {
		settlePersist(<-persistedCh)
	}
	// Drain remaining pipe bytes. A descendant that inherited the pipe can
	// keep EOF unreachable; bound the wait, then force-close (the pumps then
	// see a benign os.ErrClosed which we do not report).
	drainDeadline := time.NewTimer(5 * time.Second)
	defer drainDeadline.Stop()
	for pumpsRemaining > 0 {
		select {
		case pumpErr := <-pumps:
			pumpsRemaining--
			if pumpErr != nil && !errors.Is(pumpErr, os.ErrClosed) {
				pumpFailed = true
				logFailure("run log pump failed", pumpErr, "run", r.ID)
				writeSystem(w, r.ID, "log pump error: "+pumpErr.Error())
			}
		case <-drainDeadline.C:
			writeSystem(w, r.ID, "log pipes still held by descendants; closing")
			killGroup(pgid, syscall.SIGKILL)
			closePipe(stdoutR)
			closePipe(stderrR)
		}
	}
	closePipe(stdoutR)
	closePipe(stderrR)
	if groupAlive(pgid) {
		killGroup(pgid, syscall.SIGKILL)
	}
	groupGone = true
	status, reason, code, signal := classify(waitErr, cause, d.SuccessCodes)
	if startErr != nil {
		logFailure("starting run failed", startErr, "run", r.ID, "job", d.Name)
		noted := make(chan struct{})
		go func() { defer close(noted); s.sysLog(w, r.ID, "start error: "+startErr.Error()) }()
		s.joinBounded(noted, r.ID, "start-error system line")
		status, reason, code, signal = "failed", "start_error", nil, ""
	}
	// The start-up system line should land before the sink is closed, but a
	// stalled sink must not hold the terminal transition forever.
	s.joinBounded(startDone, r.ID, "start-up system line")
	// Close the log sink before the terminal transition so a wait=true
	// reader can never observe a finished run with an unfinalized tail.
	bytes, truncated := w.Stats()
	truncated = truncated || pumpFailed
	if err := s.sealLogs(r.ID); err != nil {
		// ADR-8 2A: a log-storage failure never changes the execution result.
		// Keep the real status, record that output may be incomplete.
		logFailure("finalizing run logs failed; keeping execution status, marking logs truncated", err, "run", r.ID)
		truncated = true
	}
	s.complete(r, d, a, terminal{status: status, reason: reason, code: code, signal: signal, ended: time.Now().UTC(), bytes: bytes, truncated: truncated, retry: true, usage: exitUsage(cmd.ProcessState)})
}

// persistStart records the running transition. ADR-16: a database that cannot
// take it never stops the process; the transition joins the run's deferred
// history instead. Only a refused transition (the row is no longer pending, for
// example it was deleted) is returned, and the caller stops the process.
func (s *Service) persistStart(r model.Run, d model.Definition, a *activeRun, info startInfo) error {
	if a.unrecorded {
		return nil
	}
	set := func(it *finalItem) { it.start, it.started = true, info }
	if s.spooled(r.ID, set) {
		return nil
	}
	if !s.health.down.Load() {
		ctx, cancel := context.WithTimeout(context.Background(), startPersistTimeout)
		err := s.store.StartRun(ctx, r.ID, info.pid, info.pgid, info.id, info.at)
		cancel()
		if err == nil {
			s.storageRecovered()
			return nil
		}
		if errors.Is(err, store.ErrInvalidTransition) {
			return err
		}
		s.storageFailed(err)
	}
	if !s.spool(r, d, set) {
		s.historyLost(r, "running state")
	}
	return nil
}

func (s *Service) finishStartError(r model.Run, d model.Definition, a *activeRun, w *logstore.Writer, err error) {
	logFailure("starting run failed", err, "run", r.ID, "job", d.Name)
	writeSystem(w, r.ID, "start error: "+err.Error())
	bytes, truncated := w.Stats()
	if closeErr := s.sealLogs(r.ID); closeErr != nil {
		slog.Error("finalizing failed-run logs failed", "run", r.ID, "error", closeErr)
		truncated = true
	}
	s.complete(r, d, a, terminal{status: "failed", reason: "start_error", ended: time.Now().UTC(), bytes: bytes, truncated: truncated, retry: true})
}

// terminal is the outcome of a run that has stopped executing.
type terminal struct {
	status, reason string
	code           *int
	signal         string
	ended          time.Time
	bytes          int64
	truncated      bool
	retry          bool // whether a failed job may schedule its next attempt
	usage          *model.ResourceUsage
}

// complete records a run's terminal state and announces it. Execution first
// (ADR-16): the outcome is kept in memory for supervision, and the completion
// callback and any retry are issued even when the terminal write cannot be
// stored now. A failed write joins the run's deferred history; nothing here
// holds a capacity slot or delays the run's done signal beyond one bounded
// inline attempt while storage is believed healthy.
func (s *Service) complete(r model.Run, d model.Definition, a *activeRun, t terminal) {
	s.recordOutcome(r, t)
	setTerminal := func(it *finalItem) { it.done, it.t = true, t }
	switch {
	case a != nil && a.unrecorded:
	case s.spooled(r.ID, setTerminal):
		// The row (or its running state) is still waiting: keep the order.
	case !s.health.down.Load():
		err := s.finishRun(r.ID, historySynced(d), t.status, t.reason, t.code, t.signal, t.ended, t.bytes, t.truncated, t.usage)
		if err == nil {
			s.storageRecovered()
			s.persistLag.observe(t.ended)
			break
		}
		if errors.Is(err, store.ErrInvalidTransition) {
			logFailure("persisting terminal run state rejected", err, "run", r.ID, "status", t.status)
			return
		}
		s.storageFailed(err)
		logFailure("persisting terminal run state failed; writing it in the background", err, "run", r.ID, "status", t.status)
		fallthrough
	default:
		if !s.spool(r, d, setTerminal) && !s.isClosing() {
			s.historyLost(r, "terminal state")
		}
	}
	s.finished(r, d, t)
}

// recordOutcome keeps the in-memory outcome of a startup run for its waiter.
func (s *Service) recordOutcome(r model.Run, t terminal) {
	if r.Trigger != "startup" {
		return
	}
	out := r.Clone()
	out.Status, out.EndReason, out.ExitCode, out.Signal, out.EndedAt = t.status, t.reason, t.code, t.signal, &t.ended
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.outcomes) >= maxOutcomes {
		for id := range s.outcomes {
			delete(s.outcomes, id)
			break
		}
	}
	s.outcomes[r.ID] = out
}

// TakeOutcome returns, once, the in-memory outcome of a finished startup run
// (a worker lifetime or an [[init]] task). It is available as soon as the
// run's Wait channel closes, whether or not the database stored it.
func (s *Service) TakeOutcome(id string) (model.Run, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.outcomes[id]
	delete(s.outcomes, id)
	return r, ok
}

// finished announces a completed run: the completion callback and the retry
// policy. It does not depend on the terminal state being stored.
func (s *Service) finished(r model.Run, d model.Definition, t terminal) {
	r.Status, r.EndReason, r.ExitCode, r.Signal, r.EndedAt = t.status, t.reason, t.code, t.signal, &t.ended
	r.ResourceUsage = t.usage
	s.notifyFinished(r, d)
	if t.retry {
		s.scheduleRetry(r, d)
	}
}

// historySynced reports whether d's run rows and terminal states keep
// per-write FULL durability under deferred history sync (ADR-23). An
// on_history_unavailable = "skip" job only runs after its pending row was
// committed durably (ADR-19), so its history is never deferred.
func historySynced(d model.Definition) bool {
	return d.Kind == model.KindJob && d.OnHistoryUnavailable == "skip"
}

func (s *Service) finishRun(id string, synced bool, status, reason string, code *int, signal string, ended time.Time, bytes int64, truncated bool, usage *model.ResourceUsage) error {
	if s.finishHook != nil {
		if err := s.finishHook(id); err != nil {
			return fmt.Errorf("persist terminal run state: %w", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	for attempt := range 5 {
		if synced {
			err = s.store.FinishRunSynced(ctx, id, status, reason, code, signal, ended, bytes, truncated, usage)
		} else {
			err = s.store.FinishRunWithUsage(ctx, id, status, reason, code, signal, ended, bytes, truncated, usage)
		}
		if err == nil {
			return nil
		}
		if errors.Is(err, store.ErrInvalidTransition) || ctx.Err() != nil {
			return fmt.Errorf("persist terminal run state: %w", err)
		}
		if attempt < 4 {
			timer := time.NewTimer(time.Duration(1<<attempt) * 50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("persist terminal run state: %w", errors.Join(err, ctx.Err()))
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("persist terminal run state: %w", err)
}

func (s *Service) notifyFinished(r model.Run, d model.Definition) {
	if s.onFinished != nil {
		if err := fault.Call(func() error {
			// A definition without alert channels is not retained by the
			// dispatcher, so it needs no private copy.
			if len(d.Alerts) > 0 {
				d = d.Clone()
			}
			s.onFinished(r.Clone(), d)
			return nil
		}); err != nil {
			logFailure("run completion callback panicked", err, "run", r.ID, "job", d.Name)
		}
	}
}
func buildCommandWithTrustedPath(d model.Definition, r model.Run, paths []string) (*exec.Cmd, string, error) {
	cred, home, label, err := identity(d.RunAs)
	if err != nil {
		return nil, "", err
	}
	if err := trustedpath.Validate(paths); err != nil {
		return nil, "", fmt.Errorf("trusted PATH: %w", err)
	}
	env, err := environmentWithTrustedPath(d, home, r, paths)
	if err != nil {
		return nil, "", err
	}
	program := d.Shell
	args := []string{"-c", d.Command}
	if len(d.Argv) > 0 {
		program, args = d.Argv[0], d.Argv[1:]
	}
	if paths != nil && !filepath.IsAbs(program) && !strings.ContainsRune(program, filepath.Separator) {
		program, err = trustedpath.LookPath(program, paths)
	} else {
		program, err = trustedExecutable(program)
	}
	if err != nil {
		return nil, "", err
	}
	cmd := exec.Command(program, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Credential: cred}
	// A numeric UID without a passwd entry has no known home. Use only an
	// explicit job HOME for home-relative paths, never the daemon's ambient HOME.
	if home == "" {
		for _, entry := range env {
			if value, ok := strings.CutPrefix(entry, "HOME="); ok {
				home = value
			}
		}
		if home != "" && !filepath.IsAbs(home) {
			return nil, "", errors.New("env.HOME must be an absolute path when the daemon UID has no passwd home")
		}
	}
	dir := d.WorkingDir
	if dir == "" || dir == "~" {
		dir = home
	}
	if after, ok := strings.CutPrefix(dir, "~/"); ok {
		if home == "" {
			return nil, "", errors.New("working_dir uses ~ but HOME is unavailable; set env.HOME or an absolute working_dir")
		}
		dir = filepath.Join(home, after)
	}
	if d.WorkingDir == "~" && home == "" {
		return nil, "", errors.New("working_dir uses ~ but HOME is unavailable; set env.HOME or an absolute working_dir")
	}
	cmd.Dir = dir
	cmd.Env = env
	return cmd, label, nil
}
func trustedExecutable(program string) (string, error) {
	if filepath.IsAbs(program) {
		return program, nil
	}
	if strings.ContainsRune(program, filepath.Separator) {
		return "", errors.New("executable path must be absolute or a bare trusted-path name")
	}
	for _, dir := range []string{"/usr/bin", "/bin"} {
		candidate := filepath.Join(dir, program)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("executable %q not found in trusted PATH", program)
}

func identity(runAs string) (cred *syscall.Credential, home, label string, err error) {
	// Config validation rejects this too. Keep the spawn path guarded so a
	// definition persisted before that validation change cannot bypass it.
	if runAs != "" && os.Geteuid() != 0 {
		return nil, "", "", errors.New("run_as requires a root daemon")
	}
	if runAs == "" {
		current, lookupErr := lookupCurrentUser()
		if lookupErr == nil {
			return nil, current.HomeDir, current.Username, nil
		}
		return nil, "", strconv.Itoa(os.Geteuid()), nil
	}
	var u *user.User
	groupName := ""
	if runAs != "" {
		name, g, _ := strings.Cut(runAs, ":")
		groupName = g
		if _, cerr := strconv.Atoi(name); cerr == nil {
			if u, err = user.LookupId(name); err != nil {
				return nil, "", "", err
			}
		} else if u, err = user.Lookup(name); err != nil {
			return nil, "", "", err
		}
	}
	uid, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		return nil, "", "", fmt.Errorf("parse user uid: %w", err)
	}
	gid, err := strconv.ParseUint(u.Gid, 10, 32)
	if err != nil {
		return nil, "", "", fmt.Errorf("parse user gid: %w", err)
	}
	if groupName != "" {
		g, gerr := user.LookupGroup(groupName)
		if gerr != nil {
			if g, gerr = user.LookupGroupId(groupName); gerr != nil {
				return nil, "", "", gerr
			}
		}
		gid, err = strconv.ParseUint(g.Gid, 10, 32)
		if err != nil {
			return nil, "", "", fmt.Errorf("parse group gid: %w", err)
		}
	}
	if os.Geteuid() == 0 || uint32(uid) != uint32(os.Geteuid()) {
		cred = &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
	}
	return cred, u.HomeDir, u.Username, nil
}
func environmentWithTrustedPath(d model.Definition, home string, r model.Run, paths []string) ([]string, error) {
	path := "/usr/bin:/bin"
	if paths != nil {
		path = strings.Join(paths, ":")
	}
	env := []string{"PATH=" + path, "TZ=" + d.Timezone}
	if home != "" {
		env = append(env, "HOME="+home)
	}
	if d.EnvBase == "inherit" {
		env = slices.DeleteFunc(os.Environ(), func(v string) bool {
			return strings.HasPrefix(v, "MINICROND_") || (home == "" && (strings.HasPrefix(v, "HOME=") || strings.HasPrefix(v, "USER=") || strings.HasPrefix(v, "LOGNAME=")))
		})
		env = append(env, "TZ="+d.Timezone)
	}
	fileEnv, err := readEnvFile(d.EnvFile)
	if err != nil {
		return nil, fmt.Errorf("read env_file: %w", err)
	}
	for k, v := range fileEnv {
		env = append(env, k+"="+v)
	}
	for k, v := range d.Env {
		env = append(env, k+"="+v)
	}
	for k, ref := range d.SecretEnv {
		value, err := resolveSecret(ref)
		if err != nil {
			return nil, fmt.Errorf("resolve secret_env %s: %w", k, err)
		}
		env = append(env, k+"="+value)
	}
	env = append(env, "MINICROND_JOB="+d.Name, "MINICROND_RUN_ID="+r.ID, "MINICROND_TRIGGER="+r.Trigger, "MINICROND_ATTEMPT="+strconv.Itoa(r.Attempt))
	return env, nil
}
func readEnvFile(path string) (map[string]string, error) {
	out := make(map[string]string)
	if path == "" {
		return out, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
	if err != nil {
		return nil, err
	}
	if len(b) > 1<<20 {
		return nil, errors.New("env_file exceeds 1 MiB")
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			out[k] = v
		}
	}
	return out, nil
}
func resolveSecret(ref string) (string, error) {
	if name, ok := strings.CutPrefix(ref, "env:"); ok {
		v, found := os.LookupEnv(name)
		if !found {
			return "", errors.New("required environment variable is unset")
		}
		return v, nil
	}
	if path, ok := strings.CutPrefix(ref, "file:"); ok {
		f, err := os.Open(path)
		if err != nil {
			return "", err
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
		if err != nil {
			return "", err
		}
		if len(b) > 1<<20 {
			return "", errors.New("secret file exceeds 1 MiB")
		}
		return strings.TrimSuffix(string(b), "\n"), nil
	}
	return "", errors.New("invalid secret reference")
}
func stopGroup(pgid int, d model.Definition, wait <-chan error, force <-chan struct{}) error {
	grace := time.Duration(d.Grace) * time.Second
	if grace <= 0 {
		killGroup(pgid, syscall.SIGKILL)
		return <-wait
	}
	killGroup(pgid, parseSignal(d.StopSignal))
	timer := time.NewTimer(grace)
	defer timer.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var leaderErr error
	leaderDone := false
	ticks := 0
	for {
		select {
		case err := <-wait:
			leaderErr, leaderDone = err, true
			if !groupAlive(pgid) {
				return leaderErr
			}
		case <-ticker.C:
			if !leaderDone {
				continue
			}
			// kill(-pgid, 0) every tick; the procfs scan that tells zombies
			// from live members (groupAlive) only every 8th (200 ms), so a
			// descendant ignoring the stop signal costs little for the grace.
			if ticks++; !groupSignalable(pgid) || (ticks%8 == 0 && !groupAlive(pgid)) {
				return leaderErr
			}
		case <-force:
			killGroup(pgid, syscall.SIGKILL)
			if leaderDone {
				return leaderErr
			}
			return <-wait
		case <-timer.C:
			killGroup(pgid, syscall.SIGKILL)
			if leaderDone {
				return leaderErr
			}
			return <-wait
		}
	}
}

// groupAlive reports whether the process group has a member that can still
// run. Zombies count as gone: without an init that reaps orphans (no built-in
// init, no tini) they stay in the group forever and a stop would otherwise
// wait the full grace.
func groupAlive(pgid int) bool {
	if !groupSignalable(pgid) {
		return false
	}
	if runtime.GOOS != "linux" {
		return true
	}
	return groupHasLiveMember(pgid)
}

// groupSignalable reports whether the group has any member, zombies included.
func groupSignalable(pgid int) bool {
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// groupHasLiveMember scans procfs for a non-zombie member of pgid. It only
// runs after kill(-pgid, 0) found members, i.e. on stop paths. An unreadable
// procfs reports the group as alive.
func groupHasLiveMember(pgid int) bool {
	dir, err := os.Open("/proc")
	if err != nil {
		return true
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return true
	}
	want := strconv.Itoa(pgid)
	for _, name := range names {
		if name[0] < '0' || name[0] > '9' {
			continue
		}
		b, err := os.ReadFile("/proc/" + name + "/stat")
		if err != nil {
			continue
		}
		_, rest, ok := strings.CutLast(string(b), ")")
		if !ok {
			continue
		}
		// Fields after the command name: state, ppid, pgrp, ...
		fields := strings.Fields(rest)
		if len(fields) < 3 || fields[2] != want {
			continue
		}
		if fields[0] != "Z" && fields[0] != "X" {
			return true
		}
	}
	return false
}
func killGroup(pgid int, sig syscall.Signal) {
	// A zero/negative PGID can signal the daemon's own group or all processes.
	if pgid <= 0 {
		slog.Error("refusing invalid process group signal", "pgid", pgid, "signal", sig)
		return
	}
	if err := syscall.Kill(-pgid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		slog.Error("signaling process group failed", "pgid", pgid, "signal", sig, "error", err)
	}
}
func parseSignal(v string) syscall.Signal {
	switch strings.TrimPrefix(v, "SIG") {
	case "INT":
		return syscall.SIGINT
	case "HUP":
		return syscall.SIGHUP
	case "QUIT":
		return syscall.SIGQUIT
	case "USR1":
		return syscall.SIGUSR1
	case "USR2":
		return syscall.SIGUSR2
	case "KILL":
		return syscall.SIGKILL
	default:
		return syscall.SIGTERM
	}
}
func classify(err, cause error, success []int) (string, string, *int, string) {
	code := 0
	if err == nil {
		if errors.Is(cause, context.DeadlineExceeded) {
			return "timeout", "timeout", &code, ""
		}
		if cause != nil {
			return "stopped", "stop_signal", &code, ""
		}
		if slices.Contains(success, code) {
			return "succeeded", "exit", &code, ""
		}
		return "failed", "exit_nonzero", &code, ""
	}
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		code = exit.ExitCode()
		signal := ""
		if ws, ok := exit.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			signal = ws.Signal().String()
		}
		if errors.Is(cause, context.DeadlineExceeded) {
			return "timeout", "timeout", &code, signal
		}
		if cause != nil {
			return "stopped", "stop_signal", &code, signal
		}
		if slices.Contains(success, code) {
			return "succeeded", "exit", &code, signal
		}
		if signal != "" {
			return "failed", "signal", &code, signal
		}
		return "failed", "exit_nonzero", &code, ""
	}
	return "failed", "start_error", nil, ""
}
func kernelBootID() string {
	if runtime.GOOS != "linux" {
		return ""
	}
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func processIdentity(pid int) string {
	if runtime.GOOS != "linux" {
		return strconv.Itoa(pid)
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	return processStartID(string(b))
}

// processStartID extracts field 22 of /proc/PID/stat. The command name in
// field 2 can contain spaces and parentheses, so it cannot be split on spaces.
func processStartID(stat string) string {
	_, rest, ok := strings.CutLast(stat, ")")
	if !ok {
		return ""
	}
	fields := strings.Fields(rest)
	if len(fields) > 19 {
		return fields[19]
	}
	return ""
}

func (s *Service) CleanupRecovered(runs []model.Run) {
	if runtime.GOOS != "linux" {
		return
	}
	for _, r := range runs {
		if r.BootID == s.bootID && r.PGID > 0 && r.PID > 0 && r.ProcessStartID != "" && processIdentity(r.PID) == r.ProcessStartID {
			killGroup(r.PGID, syscall.SIGTERM)
			time.Sleep(100 * time.Millisecond)
			killGroup(r.PGID, syscall.SIGKILL)
		}
	}
}
func (s *Service) Stop(id string) error {
	if s.stopActive(id) {
		return nil
	}
	// A queued run has no process yet: cancel it in the queue. Taking admission
	// serializes with the drain, so a run that is just being started is seen as
	// active afterwards instead of racing the cancel.
	ctx, cancel := context.WithTimeout(s.stopCtx, 5*time.Second)
	defer cancel()
	if err := s.acquireAdmission(ctx); err != nil {
		return os.ErrNotExist
	}
	defer func() { <-s.admission }()
	if s.stopActive(id) {
		return nil
	}
	if err := s.store.CancelQueued(ctx, id, time.Now()); err != nil {
		if !errors.Is(err, store.ErrInvalidTransition) {
			logFailure("cancelling queued run failed", err, "run", id)
		}
		return os.ErrNotExist
	}
	s.queue.depth.Add(-1)
	return nil
}

// StopForShutdown stops run id as part of daemon shutdown, so its grace is
// capped by scheduler.shutdown_grace like the runs Shutdown stops itself.
// Worker supervision stops its runs this way when the daemon is stopping.
func (s *Service) StopForShutdown(id string) bool {
	s.mu.Lock()
	a := s.active[id]
	s.mu.Unlock()
	if a == nil {
		return false
	}
	a.cancel(ErrShutdown)
	return true
}

func (s *Service) stopActive(id string) bool {
	s.mu.Lock()
	a := s.active[id]
	s.mu.Unlock()
	if a == nil {
		return false
	}
	a.cancel(ErrStopped)
	return true
}

// BeginShutdown stops admission without waiting for anything: new triggers
// and triggers queued behind a slow one fail with ErrShutdown, and pending
// retries stop. The daemon calls it before stopping the scheduler so a
// scheduler loop blocked in Trigger is released. Safe to call repeatedly.
func (s *Service) BeginShutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return
	}
	s.closing = true
	close(s.stopping)
	s.stopCancel()
	go func() {
		s.bg.Wait()
		close(s.retryDone)
	}()
}

// Shutdown stops admission, cancels every active run, and waits for runs,
// in-flight admissions and finalizers until ctx ends. It never waits for the
// admission mutex, so a trigger stuck in storage or log setup cannot delay
// it. On expiry runs are force-killed and joined for at most forcedRunJoin;
// work that ignores cancellation (storage calls without a deadline) can still
// outlive the returned error, which callers must treat as "databases may still
// be in use".
// SetShutdownGrace caps each run's grace at shutdown (scheduler.shutdown_grace);
// zero or negative removes the cap.
func (s *Service) SetShutdownGrace(d time.Duration) { s.shutdownGrace.Store(int64(max(d, 0))) }

// shutdownGraceFor returns the grace, in seconds, for a run stopped by
// Shutdown. A grace of 0 (immediate SIGKILL) is never lengthened.
func (s *Service) shutdownGraceFor(grace int) int {
	limit := time.Duration(s.shutdownGrace.Load())
	if limit <= 0 || time.Duration(grace)*time.Second <= limit {
		return grace
	}
	return max(int(limit/time.Second), 1)
}

func (s *Service) Shutdown(ctx context.Context) error {
	s.BeginShutdown()
	s.mu.Lock()
	runs := make([]*activeRun, 0, len(s.active))
	for _, a := range s.active {
		runs = append(runs, a)
		a.cancel(ErrShutdown)
	}
	s.mu.Unlock()
	for _, a := range runs {
		select {
		case <-a.done:
		case <-ctx.Done():
			s.mu.Lock()
			for _, remaining := range runs {
				if !remaining.forced {
					remaining.forced = true
					close(remaining.force)
				}
				if remaining.pgid > 0 {
					killGroup(remaining.pgid, syscall.SIGKILL)
				}
			}
			s.mu.Unlock()
			// Killed runs still drain pipes, finalize logs, and persist their
			// terminal state. Give them a short, bounded join so they do not
			// race the daemon closing its databases.
			join := time.NewTimer(forcedRunJoin)
			defer join.Stop()
			for _, remaining := range runs {
				select {
				case <-remaining.done:
				case <-join.C:
					return ctx.Err()
				}
			}
			return ctx.Err()
		}
	}
	// Triggers already past the closing check may still be using storage.
	// They unwind at registration; their own contexts bound the setup.
	admitted := make(chan struct{})
	go func() {
		s.admissions.Wait()
		close(admitted)
	}()
	select {
	case <-admitted:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.retryDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pipe drains one output stream into the run's log; tests replace it to inject
// pump failures.
func (s *Service) pipe(w *logstore.Writer, stream logstore.Stream, r io.Reader) error {
	if s.pipeHook != nil {
		return s.pipeHook(w, stream, r)
	}
	return w.Pipe(stream, r)
}

// sysLog writes a run's system line; tests replace it per Service to stall the
// log sink.
func (s *Service) sysLog(w *logstore.Writer, runID, message string) {
	if s.systemLog != nil {
		s.systemLog(w, runID, message)
		return
	}
	writeSystem(w, runID, message)
}

// stopWithNote terminates the process group and writes a system line
// concurrently: log I/O must never delay the signal, only the cleanup after it.
func (s *Service) stopWithNote(w *logstore.Writer, runID, note string, pgid int, d model.Definition, wait <-chan error, force <-chan struct{}) error {
	noted := make(chan struct{})
	go func() {
		defer close(noted)
		s.sysLog(w, runID, note)
	}()
	err := stopGroup(pgid, d, wait, force)
	s.joinBounded(noted, runID, "stop system line")
	return err
}

// systemWriteJoin bounds how long the startup gate and run cleanup wait for
// a system-line write. An abandoned write finishes (or fails against the sealed
// writer) on its own; Seal itself remains bounded only by the log store.
const defaultSystemWriteJoin = 5 * time.Second

func (s *Service) joinBounded(done <-chan struct{}, runID, what string) {
	select {
	case <-done:
		return
	default:
	}
	limit := defaultSystemWriteJoin
	if s.systemWriteJoin > 0 {
		limit = s.systemWriteJoin
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		slog.Error("log sink stalled; not waiting for system line write", "run", runID, "write", what)
	}
}

// sealLogs closes a run's log sink; sealHook lets tests inject failures.
func (s *Service) sealLogs(id string) error {
	if s.sealHook != nil {
		return s.sealHook(id)
	}
	return s.logs.Seal(id)
}

func logFailure(message string, err error, attrs ...any) {
	attrs = append(attrs, "error", err)
	if panicErr, ok := errors.AsType[*fault.PanicError](err); ok {
		attrs = append(attrs, "stack", string(panicErr.Stack))
	}
	slog.Error(message, attrs...)
}

func writeSystem(w *logstore.Writer, runID, message string) {
	// A degraded writer discards output by policy (ADR-8 2A) and has logged
	// its failure once; do not log every system line it cannot store.
	if err := w.Write(logstore.System, []byte(message), 0); err != nil && !errors.Is(err, logstore.ErrNoChunk) {
		logFailure("writing run system log failed", err, "run", runID)
	}
}

func closePipe(pipe *os.File) {
	if err := pipe.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		slog.Error("closing process pipe failed", "error", err)
	}
}
