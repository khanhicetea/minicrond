package supervisor

import (
	"testing"
	"time"

	"github.com/khanhicetea/minicrond/internal/model"
)

// A registry edit reconciles; it is not an operator reset. Saving an unrelated
// definition must leave a stopped worker stopped, a finished restart = "never"
// worker finished and an exhausted worker exhausted. A change to the worker's
// own definition, and a reload, still start it.
func TestReconcileLeavesUnchangedWorkersAlone(t *testing.T) {
	st, sup := setup(t)
	held := workerDef("held", "", []string{"/bin/sleep", "30"}, 0, 5)
	oneshot := workerDef("oneshot", "", []string{"/bin/true"}, 0, 5)
	oneshot.Restart = "never"
	crasher := workerDef("crasher", "", []string{"/bin/false"}, 5, 2)
	for _, d := range []model.Definition{held, oneshot, crasher} {
		if _, err := st.PutDefinition(t.Context(), d, 0, "test"); err != nil {
			t.Fatal(err)
		}
	}
	defs := func() []model.Definition {
		t.Helper()
		defs, err := st.Definitions(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return defs
	}
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if err := sup.Reload(defs()); err != nil {
		t.Fatal(err)
	}
	wait("held never started", func() bool { return sup.State("held").Active })
	if err := sup.Stop("held"); err != nil {
		t.Fatal(err)
	}
	wait("workers never settled", func() bool {
		return !sup.State("held").Active && sup.State("crasher").Status == "exhausted" && runCount(t, st, "oneshot") == 1
	})
	time.Sleep(200 * time.Millisecond) // let the loops leave
	before := map[string]int{"held": runCount(t, st, "held"), "oneshot": runCount(t, st, "oneshot"), "crasher": runCount(t, st, "crasher")}

	// Someone saves an unrelated job.
	job := model.Definition{Name: "unrelated", Kind: model.KindJob, Argv: []string{"/bin/true"}, Schedule: "0 3 * * *", Timezone: "UTC", OnOverlap: "skip", CatchUp: "none", SuccessCodes: []int{0}}
	if _, err := st.PutDefinition(t.Context(), job, 0, "test"); err != nil {
		t.Fatal(err)
	}
	if err := sup.Reconcile(defs()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	for name, want := range before {
		if got := runCount(t, st, name); got != want {
			t.Errorf("%s ran again after an unrelated edit: %d runs, want %d", name, got, want)
		}
	}
	if s := sup.State("held"); !s.Held || s.Active {
		t.Errorf("operator hold lost by an unrelated edit: %+v", s)
	}
	if s := sup.State("crasher"); s.Status != "exhausted" {
		t.Errorf("exhaustion cleared by an unrelated edit: %+v", s)
	}

	// Editing the worker itself starts the new revision.
	stored, _, err := st.Definition(t.Context(), "oneshot")
	if err != nil {
		t.Fatal(err)
	}
	stored.Argv = []string{"/bin/sh", "-c", "exit 0"}
	if _, err := st.PutDefinition(t.Context(), stored, stored.Revision, "test"); err != nil {
		t.Fatal(err)
	}
	if err := sup.Reconcile(defs()); err != nil {
		t.Fatal(err)
	}
	wait("an edited worker did not start", func() bool { return runCount(t, st, "oneshot") == before["oneshot"]+1 })
	if got := runCount(t, st, "held"); got != before["held"] {
		t.Errorf("held ran after another worker's edit: %d runs", got)
	}

	// A reload is the operator reset: it lifts the hold.
	if err := sup.Reload(defs()); err != nil {
		t.Fatal(err)
	}
	wait("reload did not lift the hold", func() bool { return sup.State("held").Active })
}
