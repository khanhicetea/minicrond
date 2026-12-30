package supervisor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/khanhicetea/minicrond/internal/model"
	"github.com/khanhicetea/minicrond/internal/store"
)

// Each fake lifetime completes immediately with a persisted terminal result.
type instantExecutor struct {
	store  *store.Store
	status string
	starts int
	limit  int
	cancel context.CancelFunc
}

func (e *instantExecutor) Trigger(ctx context.Context, d model.Definition, hash, trigger string, scheduled *time.Time) (model.Run, error) {
	e.starts++
	now := time.Now().UTC()
	r := model.Run{ID: fmt.Sprintf("instant-%d", e.starts), DefinitionID: d.ID, Job: d.Name, Kind: d.Kind, Status: e.status, QueuedAt: now, EndedAt: &now, Trigger: trigger, DefinitionHash: hash}
	err := e.store.CreateRun(ctx, r)
	if e.starts == e.limit {
		e.cancel()
	}
	return r, err
}
func (*instantExecutor) Wait(string) <-chan struct{}          { return nil }
func (*instantExecutor) Finalizing(string) bool               { return false }
func (*instantExecutor) TakeOutcome(string) (model.Run, bool) { return model.Run{}, false }
func (*instantExecutor) Stop(string) error                    { return nil }
func (*instantExecutor) StopForShutdown(string) bool          { return false }

func TestQuickTerminalOutcomes(t *testing.T) {
	for _, status := range []string{"succeeded", "failed"} {
		t.Run(status, func(t *testing.T) {
			st, s := setup(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fake := &instantExecutor{store: st, status: status, limit: 8, cancel: cancel}
			s.exec = fake
			d := workerDef("instant", "", []string{"/bin/true"}, 30, 3)
			d.RestartDelay = 0
			if _, err := st.PutDefinition(t.Context(), d, 0, "test"); err != nil {
				t.Fatal(err)
			}
			d, _, err := st.Definition(t.Context(), d.Name)
			if err != nil {
				t.Fatal(err)
			}
			d.RestartDelay = 0
			s.loop(ctx, d)
			want := 3
			if status == "succeeded" {
				want = 8
			}
			if fake.starts != want {
				t.Fatalf("starts=%d, want %d", fake.starts, want)
			}
			if status == "succeeded" && s.State(d.Name).Failures != 0 {
				t.Fatal("successful exits consumed crash budget")
			}
		})
	}
}

// graceExecutor holds each triggered run until Stop is called AND the test
// closes the release channel, letting tests interleave Stop/Reconcile during
// Restart's grace period deterministically.
type graceExecutor struct {
	mu      sync.Mutex
	starts  int
	started chan struct{}
	stopped chan struct{}
	release chan struct{}
	dones   map[string]chan struct{}
}

func newGraceExecutor() *graceExecutor {
	return &graceExecutor{
		started: make(chan struct{}, 8),
		stopped: make(chan struct{}, 8),
		release: make(chan struct{}),
		dones:   make(map[string]chan struct{}),
	}
}

func (e *graceExecutor) Trigger(_ context.Context, d model.Definition, hash, trigger string, _ *time.Time) (model.Run, error) {
	e.mu.Lock()
	e.starts++
	id := fmt.Sprintf("grace-%d", e.starts)
	done := make(chan struct{})
	e.dones[id] = done
	e.mu.Unlock()
	e.started <- struct{}{}
	return model.Run{ID: id, DefinitionID: d.ID, Job: d.Name, Kind: d.Kind, Status: "running", Trigger: trigger, DefinitionHash: hash}, nil
}

func (e *graceExecutor) Wait(id string) <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dones[id]
}

func (*graceExecutor) Finalizing(string) bool { return false }
func (*graceExecutor) TakeOutcome(id string) (model.Run, bool) {
	return model.Run{ID: id, Status: "stopped"}, true
}

func (e *graceExecutor) Stop(id string) error {
	e.mu.Lock()
	done := e.dones[id]
	delete(e.dones, id)
	e.mu.Unlock()
	if done != nil {
		select {
		case e.stopped <- struct{}{}:
		default:
		}
		go func() {
			<-e.release
			close(done)
		}()
	}
	return nil
}

func (e *graceExecutor) StopForShutdown(id string) bool {
	_ = e.Stop(id)
	return true
}

func (e *graceExecutor) startCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.starts
}

func TestRestartCancelledByStopDuringGrace(t *testing.T) {
	_, s := setup(t)
	fake := newGraceExecutor()
	s.exec = fake
	d := workerDef("grace-stop", "", []string{"/bin/sleep", "60"}, 30, 3)
	if err := s.Reload([]model.Definition{d}); err != nil {
		t.Fatal(err)
	}
	<-fake.started
	if err := s.Restart(d); err != nil {
		t.Fatal(err)
	}
	<-fake.stopped
	// Operator stops the worker while Restart is waiting for grace exit.
	if err := s.Stop(d.Name); err != nil {
		t.Fatal(err)
	}
	close(fake.release)
	// Wait for the old loop to finish and ensure Restart's goroutine settles.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if st := s.State(d.Name); !st.Active && st.Held {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Give any erroneously scheduled replacement a chance to run before Shutdown.
	time.Sleep(50 * time.Millisecond)
	s.Shutdown()
	if got := fake.startCount(); got != 1 {
		t.Fatalf("starts = %d, want 1 (Stop during Restart grace must keep worker stopped)", got)
	}
}

func TestRestartCancelledByReconcileDisableOrRemoveDuringGrace(t *testing.T) {
	for _, tc := range []struct {
		name string
		next func(model.Definition) []model.Definition
	}{
		{
			name: "disabled",
			next: func(d model.Definition) []model.Definition {
				disabled := false
				d.Enabled = &disabled
				return []model.Definition{d}
			},
		},
		{
			name: "removed",
			next: func(model.Definition) []model.Definition {
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, s := setup(t)
			fake := newGraceExecutor()
			s.exec = fake
			d := workerDef("grace-reconcile", "", []string{"/bin/sleep", "60"}, 30, 3)
			if err := s.Reload([]model.Definition{d}); err != nil {
				t.Fatal(err)
			}
			<-fake.started
			if err := s.Restart(d); err != nil {
				t.Fatal(err)
			}
			<-fake.stopped
			reconcileDone := make(chan error, 1)
			go func() {
				reconcileDone <- s.Reconcile(tc.next(d))
			}()
			// Wait until Reconcile has bumped restartSeq (or entered its wait).
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				s.mu.Lock()
				_, hasPending := s.restartDefs[d.Name]
				s.mu.Unlock()
				if !hasPending {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			close(fake.release)
			if err := <-reconcileDone; err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			time.Sleep(50 * time.Millisecond)
			s.Shutdown()
			if got := fake.startCount(); got != 1 {
				t.Fatalf("starts = %d, want 1 (Reconcile %s during Restart grace must not revive worker)", got, tc.name)
			}
		})
	}
}
