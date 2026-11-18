package run

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"
)

const holdExec model.TaskExecutor = "Hold Test"

var (
	holdStart = make(chan struct{}, 4)
	holdGate  = make(chan struct{})
)

// holdRunner blocks until holdGate is closed.
type holdRunner struct{ leaseTestRunner }

func (r *holdRunner) Name() string { return string(holdExec) }
func (r *holdRunner) Run(Workflow) error {
	holdStart <- struct{}{}
	<-holdGate
	return nil
}
func (r *holdRunner) Monitor(w Workflow) error { return r.Run(w) }

func init() { RegisterTaskRunner(holdExec, &holdRunner{}) }

// Shutting a monitor down must let go of its leases at once, so another monitor
// can take the workflows over without waiting for the leases to expire, and
// must not report the abandoned workflow as finished.
func TestShutdownReleasesLeases(t *testing.T) {
	const class = "shutdown-release"
	// its own engine (same database), so we can give it its own notifier
	var notified atomic.Int32
	eng := NewEngine(testEng.stores)
	eng.PollInterval = time.Millisecond
	eng.Notifier = func(model.WorkflowCompleteMsg) error { notified.Add(1); return nil }

	// hold, then a second task that must never start once the monitor is gone
	w := &model.Workflow{Name: "shutdown", Class: class, Tasks: []model.Task{
		{Key: "shutdown", Executor: holdExec, TimeoutMinutes: 1},
		{Key: "shutdown-after", Executor: countExec, TimeoutMinutes: 1, DependsOn: []string{"shutdown"}}}}
	if err := testEng.SaveWorkflow(w); err != nil {
		t.Fatal(err)
	}
	m := eng.NewMonitor(class)
	m.LeaseTTL = time.Minute // long, so only an explicit release can free it in time
	m.Heartbeat = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { m.Run(ctx); close(stopped) }()
	defer func() {
		cancel()
		select {
		case <-holdGate: // already open
		default:
			close(holdGate)
		}
	}()

	select {
	case <-holdStart:
	case <-time.After(10 * time.Second):
		t.Fatal("task never started")
	}
	if got, _ := testEng.loadWorkflow(w.Id); got.ClaimedBy != m.ID || got.Status != model.StatusRunning {
		t.Fatalf("before shutdown: claimedBy %q status %s", got.ClaimedBy, got.Status)
	}
	if ok, _ := testEng.claim(w.Id, "other", time.Minute); ok {
		t.Fatal("another monitor claimed a live lease")
	}

	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the monitor did not stop")
	}
	got, _ := testEng.loadWorkflow(w.Id)
	if got.ClaimedBy != "" || got.LeaseUntil == nil || got.LeaseUntil.After(time.Now()) {
		t.Fatalf("lease not released: claimedBy %q until %v", got.ClaimedBy, got.LeaseUntil)
	}
	if got.Status != model.StatusRunning {
		t.Errorf("an abandoned workflow should stay Running for its successor, not %s", got.Status)
	}
	// a successor can take it right now, a minute before the old lease would have lapsed
	if ok, err := testEng.claim(w.Id, "successor", time.Minute); err != nil || !ok {
		t.Fatalf("successor could not claim the released workflow: %v %v", ok, err)
	}
	defer testEng.release(w.Id, "successor")

	// let the abandoned task finish: it must not write a final state or report one
	close(holdGate)
	time.Sleep(400 * time.Millisecond)
	got, _ = testEng.loadWorkflow(w.Id)
	if got.Status != model.StatusRunning || got.ClaimedBy != "successor" {
		t.Errorf("abandoned monitor changed the workflow: status %s, claimedBy %q", got.Status, got.ClaimedBy)
	}
	if n := timesRun("shutdown-after"); n != 0 {
		t.Errorf("an abandoned workflow went on to start %d more task(s)", n)
	}
	if n := notified.Load(); n != 0 {
		t.Errorf("%d completion notifications for a workflow that did not finish here", n)
	}
	// and the stopped monitor takes no new work
	if m.launch(&model.Workflow{Id: w.Id}) {
		t.Error("a stopped monitor launched a workflow")
	}
}

// Engines are independent: each sees only its own stores.
func TestEnginesAreIsolated(t *testing.T) {
	dir, err := os.MkdirTemp("", "wf-engine")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	other, err := store.OpenSQLite(filepath.Join(dir, "other.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	e2 := NewEngine(other)

	wf := model.Workflow{Name: "only-in-the-other-engine", Class: "isolated", Tasks: []model.Task{
		{Key: "a", Executor: flakyExec, Payload: flakyPayload{}}}}
	if err := e2.CreateWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	if _, err := e2.loadWorkflow(wf.Id); err != nil {
		t.Fatalf("the engine that created it cannot see it: %v", err)
	}
	if _, err := testEng.loadWorkflow(wf.Id); err == nil {
		t.Fatal("another engine, with other stores, can see it")
	}
	// executors registered on one engine are not available on another
	const only model.TaskExecutor = "Only On The Second Engine"
	if err := e2.RegisterTaskRunner(only, &flakyRunner{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e2.getTaskRunner(&model.Task{Key: "x", Executor: only}); err != nil {
		t.Errorf("the engine it was registered on cannot find it: %v", err)
	}
	if _, err := testEng.getTaskRunner(&model.Task{Key: "x", Executor: only}); err == nil {
		t.Error("an executor registered on one engine leaked into another")
	}
}

// A monitor that loses its lease reports nothing for the workflow either: the
// monitor that holds it now will say how it ends.
const lostExec model.TaskExecutor = "Lost Lease Test"

var (
	lostStart = make(chan struct{}, 1)
	lostGate  = make(chan struct{})
)

type lostRunner struct{ leaseTestRunner }

func (r *lostRunner) Name() string { return string(lostExec) }
func (r *lostRunner) Run(Workflow) error {
	lostStart <- struct{}{}
	<-lostGate
	return nil
}
func (r *lostRunner) Monitor(w Workflow) error { return r.Run(w) }

func init() { RegisterTaskRunner(lostExec, &lostRunner{}) }

func TestLostLeaseSendsNoNotification(t *testing.T) {
	const class = "lease-lost-notify"
	var notified atomic.Int32
	eng := NewEngine(testEng.stores)
	eng.PollInterval = time.Millisecond
	eng.LeaseTTL, eng.LeaseHeartbeat = 600*time.Millisecond, 100*time.Millisecond
	eng.Notifier = func(model.WorkflowCompleteMsg) error { notified.Add(1); return nil }
	w := saveLeaseWorkflow(t, class, "lost-notify", lostExec)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.RunMonitor(ctx, class)
	select {
	case <-lostStart:
	case <-time.After(10 * time.Second):
		t.Fatal("task never started")
	}
	// steal the lease, let the renewals fail, then let the task finish
	testEng.stores.Workflows.Update(context.Background(), w.Id,
		map[string]any{"claimedBy": "thief", "leaseUntil": time.Now().UTC().Add(time.Hour)}, nil)
	time.Sleep(400 * time.Millisecond)
	close(lostGate)
	time.Sleep(500 * time.Millisecond)
	if n := notified.Load(); n != 0 {
		t.Errorf("%d completion notifications from a monitor that lost the workflow", n)
	}
}
