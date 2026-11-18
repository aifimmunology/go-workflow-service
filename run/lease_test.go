package run

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const (
	countExec model.TaskExecutor = "LeaseTestCount"
	blockExec model.TaskExecutor = "LeaseTestBlock"
)

var (
	runCounts  sync.Map // task key -> *atomic.Int32
	blockGate  = make(chan struct{})
	blockStart = make(chan struct{}, 8)
)

type leaseTestRunner struct {
	task WorkflowTask
	exec model.TaskExecutor
}

func (r *leaseTestRunner) Name() string                   { return string(r.exec) }
func (r *leaseTestRunner) ExpectedRuntime() time.Duration { return time.Minute }
func (r *leaseTestRunner) CanRetry() bool                 { return false }
func (r *leaseTestRunner) SetTask(t WorkflowTask)         { r.task = t }
func (r *leaseTestRunner) Monitor(w Workflow) error       { return r.Run(w) }
func (r *leaseTestRunner) Run(Workflow) error {
	c, _ := runCounts.LoadOrStore(r.task.Key(), new(atomic.Int32))
	c.(*atomic.Int32).Add(1)
	if r.exec == blockExec {
		blockStart <- struct{}{}
		<-blockGate
	} else {
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

type countRunner struct{ leaseTestRunner }
type blockRunner struct{ leaseTestRunner }

func (r *countRunner) Name() string { return string(countExec) }
func (r *countRunner) SetTask(t WorkflowTask) {
	r.exec = countExec
	r.leaseTestRunner.SetTask(t)
}
func (r *blockRunner) Name() string { return string(blockExec) }
func (r *blockRunner) SetTask(t WorkflowTask) {
	r.exec = blockExec
	r.leaseTestRunner.SetTask(t)
}

func init() {
	RegisterTaskRunner(countExec, &countRunner{})
	RegisterTaskRunner(blockExec, &blockRunner{})
}

func timesRun(key string) int32 {
	if c, ok := runCounts.Load(key); ok {
		return c.(*atomic.Int32).Load()
	}
	return 0
}

func newLeaseMonitor(t *testing.T, class string) *Monitor {
	m := testEng.NewMonitor(class)
	m.LeaseTTL = 600 * time.Millisecond
	m.Heartbeat = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go m.Run(ctx)
	return m
}

func saveLeaseWorkflow(t *testing.T, class, key string, exec model.TaskExecutor) *model.Workflow {
	t.Helper()
	w := &model.Workflow{Name: key, Class: class, Tasks: []model.Task{
		{Key: key, Executor: exec, TimeoutMinutes: 1}}}
	if err := testEng.SaveWorkflow(w); err != nil {
		t.Fatal(err)
	}
	return w
}

func waitStatus(t *testing.T, id uuid.UUID, want model.Status, within time.Duration) *model.Workflow {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		w, err := testEng.loadWorkflow(id)
		if err != nil {
			t.Fatal(err)
		}
		if w.Status == want {
			return w
		}
		if time.Now().After(deadline) {
			t.Fatalf("workflow %s is %s, wanted %s", id, w.Status, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestClaimIsExclusive(t *testing.T) {
	w := saveLeaseWorkflow(t, "claim-test", "claim-exclusive", countExec)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ok, err := testEng.claim(w.Id, fmt.Sprintf("m%d", i), time.Minute)
			if err != nil {
				t.Error(err)
			}
			if ok {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d monitors claimed the same workflow", wins.Load())
	}
}

func TestClaimExpiresAndRenews(t *testing.T) {
	w := saveLeaseWorkflow(t, "claim-test", "claim-expiry", countExec)
	if ok, _ := testEng.claim(w.Id, "a", 300*time.Millisecond); !ok {
		t.Fatal("a should claim a fresh workflow")
	}
	if ok, _ := testEng.claim(w.Id, "b", time.Minute); ok {
		t.Fatal("b must not claim a live lease")
	}
	if err := testEng.renew(w.Id, "b", time.Minute); err != ErrLeaseLost {
		t.Fatalf("b renewing a lease it doesn't hold: %v", err)
	}
	if err := testEng.renew(w.Id, "a", 300*time.Millisecond); err != nil {
		t.Fatalf("a renew: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	if ok, _ := testEng.claim(w.Id, "b", time.Minute); !ok {
		t.Fatal("b should claim once a's lease has expired")
	}
	if err := testEng.renew(w.Id, "a", time.Minute); err != ErrLeaseLost {
		t.Fatalf("a should have lost the lease: %v", err)
	}
	testEng.release(w.Id, "b")
	if ok, _ := testEng.claim(w.Id, "c", time.Minute); !ok {
		t.Fatal("released workflow should be claimable immediately")
	}
}

// The whole point: several monitors share a database and every workflow runs once.
func TestTwoMonitorsRunEachWorkflowOnce(t *testing.T) {
	const class = "lease-two-monitors"
	var ws []*model.Workflow
	for i := 0; i < 20; i++ {
		ws = append(ws, saveLeaseWorkflow(t, class, fmt.Sprintf("once-%d", i), countExec))
	}
	newLeaseMonitor(t, class)
	newLeaseMonitor(t, class)
	newLeaseMonitor(t, class)
	for _, w := range ws {
		waitStatus(t, w.Id, model.StatusSucceeded, 15*time.Second)
	}
	for i, w := range ws {
		if n := timesRun(fmt.Sprintf("once-%d", i)); n != 1 {
			t.Errorf("workflow %s task ran %d times", w.Name, n)
		}
		// the status is written before the lease is released, so wait for it
		var claimedBy string
		for i := 0; i < 200; i++ {
			done, _ := testEng.loadWorkflow(w.Id)
			if claimedBy = done.ClaimedBy; claimedBy == "" {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if claimedBy != "" {
			t.Errorf("workflow %s still claimed by %q after finishing", w.Name, claimedBy)
		}
	}
}

// A workflow held by a monitor that has died is picked up once its lease lapses.
func TestExpiredLeaseIsTakenOver(t *testing.T) {
	const class = "lease-takeover"
	w := saveLeaseWorkflow(t, class, "takeover", countExec)
	if ok, _ := testEng.claim(w.Id, "dead-monitor", 700*time.Millisecond); !ok {
		t.Fatal("setup claim failed")
	}
	newLeaseMonitor(t, class)
	time.Sleep(300 * time.Millisecond)
	if n := timesRun("takeover"); n != 0 {
		t.Fatalf("ran %d times while another monitor held the lease", n)
	}
	waitStatus(t, w.Id, model.StatusSucceeded, 10*time.Second)
	if n := timesRun("takeover"); n != 1 {
		t.Fatalf("ran %d times", n)
	}
}

// A monitor that loses its lease mid-run must not overwrite its successor.
func TestLostLeaseFencesWrites(t *testing.T) {
	const class = "lease-fence"
	w := saveLeaseWorkflow(t, class, "fenced", blockExec)
	m := newLeaseMonitor(t, class)
	select {
	case <-blockStart:
	case <-time.After(10 * time.Second):
		t.Fatal("task never started")
	}
	// steal the lease out from under the running monitor
	_, err := testEng.stores.Workflows.Update(context.Background(), w.Id,
		interlocutor.Patch{"claimedBy": "thief", "leaseUntil": time.Now().UTC().Add(time.Hour)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // several heartbeats: renewal fails, run is abandoned
	close(blockGate)                   // let the task finish
	time.Sleep(500 * time.Millisecond)

	got, _ := testEng.loadWorkflow(w.Id)
	if got.Status == model.StatusSucceeded || got.Status == model.StatusHardFailed {
		t.Fatalf("stale monitor %s wrote a final status (%s) after losing its lease", m.ID, got.Status)
	}
	if got.ClaimedBy != "thief" {
		t.Fatalf("lease holder is %q, want thief", got.ClaimedBy)
	}
}
