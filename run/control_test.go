package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/google/uuid"
)

const gateExec model.TaskExecutor = "Gate Test"

// gate lets a test hold a task (identified by its key) while it acts on the
// workflow, then let it go.
type gate struct {
	started chan struct{}
	open    chan struct{}
}

var gates sync.Map // task key -> *gate

func newGate(key string) *gate {
	g := &gate{started: make(chan struct{}, 8), open: make(chan struct{})}
	gates.Store(key, g)
	return g
}

func (g *gate) release() {
	select {
	case <-g.open:
	default:
		close(g.open)
	}
}

func (g *gate) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-g.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the gated task never started")
	}
}

type gateRunner struct{ leaseTestRunner }

func (r *gateRunner) Name() string { return string(gateExec) }
func (r *gateRunner) Run(Workflow) error {
	if g, ok := gates.Load(r.task.Key()); ok {
		g.(*gate).started <- struct{}{}
		<-g.(*gate).open
	}
	return nil
}
func (r *gateRunner) Monitor(w Workflow) error { return r.Run(w) }

func init() { RegisterTaskRunner(gateExec, &gateRunner{}) }

func gateTask(key string, deps ...string) map[string]any {
	t := map[string]any{"key": key, "executor": string(gateExec)}
	if len(deps) > 0 {
		t["dependsOn"] = deps
	}
	return t
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func wfStatus(t *testing.T, id uuid.UUID) model.Status {
	t.Helper()
	w, err := testEng.loadWorkflow(id)
	if err != nil {
		t.Fatal(err)
	}
	return w.Status
}

// stays asserts the workflow keeps a status for a while (a monitor that
// overwrote it would show up within this time).
func stays(t *testing.T, id uuid.UUID, want model.Status, d time.Duration) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if got := wfStatus(t, id); got != want {
			t.Fatalf("workflow status became %s, want it to stay %s", got, want)
		}
	}
}

func submit(t *testing.T, w *model.Workflow) {
	t.Helper()
	if err := testEng.SubmitWorkflow(w); err != nil {
		t.Fatal(err)
	}
}

// Canceling a running workflow stops it for good: the task that was running
// finishes, nothing after it starts, and the monitor cannot overwrite the
// status. A watcher is told once.
func TestCancelRunningWorkflow(t *testing.T) {
	const class = "ctl-cancel"
	var notified, canceledNotes atomic.Int32
	eng := NewEngine(testEng.stores) // its own notifier
	eng.PollInterval = time.Millisecond
	eng.Notifier = func(m model.WorkflowCompleteMsg) error {
		notified.Add(1)
		if m.Status == string(model.StatusCanceled) {
			canceledNotes.Add(1)
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.RunMonitor(ctx, class)

	g := newGate("cancel-a")
	wf := model.Workflow{Name: "cancel-running", Class: class, Tasks: []model.Task{
		{Key: "cancel-a", Executor: gateExec},
		{Key: "cancel-b", Executor: flakyExec, DependsOn: []string{"cancel-a"}, Payload: flakyPayload{}}}}
	if err := eng.SubmitWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	g.waitStarted(t)

	got, err := testEng.CancelWorkflow(wf.Id)
	if err != nil || got.Status != model.StatusCanceled {
		t.Fatalf("cancel: %v %v", got, err)
	}
	g.release()
	waitFor(t, "task a to finish", 10*time.Second, func() bool {
		return statuses(t, wf.Id)["cancel-a"] == model.StatusSucceeded
	})
	stays(t, wf.Id, model.StatusCanceled, 500*time.Millisecond)
	if flakyCount("cancel-b") != 0 {
		t.Error("a task started after the workflow was canceled")
	}
	// the tasks that never ran were skipped because of the cancel; the
	// workflow must not claim that something failed
	if msg := testEng.NewRunWorkflow(mustLoad(t, wf.Id)).GetMessage(); strings.Contains(msg, "failed task") {
		t.Errorf("a canceled workflow reports a failure: %q", msg)
	}
	if s := statuses(t, wf.Id)["cancel-b"]; s != model.StatusSkipped {
		t.Errorf("the task that never ran is %s, want Skipped", s)
	}
	if canceledNotes.Load() != 1 || notified.Load() != 1 {
		t.Errorf("%d notifications (%d Canceled), want exactly one, Canceled", notified.Load(), canceledNotes.Load())
	}
}

// Pausing lets the running task finish and starts nothing else; resuming
// continues from there, keeping what succeeded.
func TestPauseThenResume(t *testing.T) {
	g := newGate("pause-a")
	wf := model.Workflow{Name: "pause-resume", Class: workflowTestingClass, Tasks: []model.Task{
		{Key: "pause-a", Executor: gateExec},
		{Key: "pause-b", Executor: flakyExec, DependsOn: []string{"pause-a"}, Payload: flakyPayload{}}}}
	submit(t, &wf)
	g.waitStarted(t)

	got, err := testEng.PauseWorkflow(wf.Id)
	if err != nil || got.Status != model.StatusPaused {
		t.Fatalf("pause: %v %v", got, err)
	}
	g.release()
	waitFor(t, "task a to finish", 10*time.Second, func() bool {
		return statuses(t, wf.Id)["pause-a"] == model.StatusSucceeded
	})
	stays(t, wf.Id, model.StatusPaused, 400*time.Millisecond)
	if flakyCount("pause-b") != 0 {
		t.Fatal("a task started while the workflow was paused")
	}

	if _, err := testEng.ResumeWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, wf.Id, model.StatusSucceeded, 10*time.Second)
	if flakyCount("pause-b") != 1 {
		t.Errorf("task b ran %d times", flakyCount("pause-b"))
	}
}

// A paused workflow that has not started yet does not start until resumed.
func TestPausedWorkflowIsNotRunUntilResumed(t *testing.T) {
	wf := model.Workflow{Name: "created-paused", Class: workflowTestingClass, Status: model.StatusPaused,
		Tasks: []model.Task{{Key: "created-paused-a", Executor: flakyExec, Payload: flakyPayload{}}}}
	if err := testEng.CreateWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	testEng.WakeMonitors()
	stays(t, wf.Id, model.StatusPaused, 300*time.Millisecond)
	if flakyCount("created-paused-a") != 0 {
		t.Fatal("a paused workflow ran")
	}
	if _, err := testEng.ResumeWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, wf.Id, model.StatusSucceeded, 10*time.Second)
}

func TestControlRules(t *testing.T) {
	kind := func(err error) interlocutor.Kind { return interlocutor.KindOf(err) }
	ok := model.Workflow{Name: "rules-done", Class: workflowTestingClass,
		Tasks: []model.Task{{Key: "rules-a", Executor: flakyExec, Payload: flakyPayload{}}}}
	submit(t, &ok)
	waitStatus(t, ok.Id, model.StatusSucceeded, 10*time.Second)

	// a finished workflow cannot be paused or canceled
	if _, err := testEng.PauseWorkflow(ok.Id); kind(err) != interlocutor.KindConflict {
		t.Errorf("pause of a Succeeded workflow: %v", err)
	}
	if _, err := testEng.CancelWorkflow(ok.Id); kind(err) != interlocutor.KindConflict {
		t.Errorf("cancel of a Succeeded workflow: %v", err)
	}
	// ...and neither can resume
	if _, err := testEng.ResumeWorkflow(ok.Id); kind(err) != interlocutor.KindConflict {
		t.Errorf("resume of a Succeeded workflow: %v", err)
	}
	// a paused one cannot be paused again, but can be canceled
	idle := model.Workflow{Name: "rules-idle", Class: "nobody", Status: model.StatusPaused,
		Tasks: []model.Task{{Key: "rules-b", Executor: flakyExec, Payload: flakyPayload{}}}}
	if err := testEng.CreateWorkflow(&idle); err != nil {
		t.Fatal(err)
	}
	if _, err := testEng.PauseWorkflow(idle.Id); kind(err) != interlocutor.KindConflict {
		t.Errorf("pause of a Paused workflow: %v", err)
	}
	if got, err := testEng.CancelWorkflow(idle.Id); err != nil || got.Status != model.StatusCanceled {
		t.Errorf("cancel of a Paused workflow: %v %v", got, err)
	}
	if _, err := testEng.CancelWorkflow(idle.Id); kind(err) != interlocutor.KindConflict {
		t.Errorf("cancel of a Canceled workflow: %v", err)
	}
	// unknown
	for name, op := range map[string]func(uuid.UUID) (*model.Workflow, error){
		"pause": testEng.PauseWorkflow, "cancel": testEng.CancelWorkflow,
		"resume": testEng.ResumeWorkflow, "reset": testEng.ResetWorkflow} {
		if _, err := op(uuid.New()); kind(err) != interlocutor.KindNotFound {
			t.Errorf("%s of an unknown workflow: %v", name, err)
		}
	}
}

// An interruptible task (a poller) is stopped by cancel, not left to time out.
func TestCancelStopsAPoller(t *testing.T) {
	orig := HTTPPollInterval
	HTTPPollInterval = 50 * time.Millisecond
	defer func() { HTTPPollInterval = orig }()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"state":"working"}`))
	}))
	defer server.Close()
	wf := model.Workflow{Name: "cancel-poller", Class: workflowTestingClass, Tasks: []model.Task{{
		Key: "cancel-poll", Executor: model.HTTPPollerExecutor, TimeoutMinutes: 5,
		Payload: HttpPollTaskPayload{URL: server.URL, Success: []string{`$.state == "done"`}}}}}
	submit(t, &wf)
	waitFor(t, "the poller to be running", 10*time.Second, func() bool {
		return statuses(t, wf.Id)["cancel-poll"] == model.StatusRunning
	})
	if _, err := testEng.CancelWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the poller to stop", 10*time.Second, func() bool {
		return statuses(t, wf.Id)["cancel-poll"] == model.StatusHardFailed
	})
	if got := wfStatus(t, wf.Id); got != model.StatusCanceled {
		t.Errorf("workflow is %s, want Canceled", got)
	}
	// (the task's status is written just before its message, so wait for the message)
	waitFor(t, "the task to say why it stopped", 5*time.Second, func() bool {
		tasks, _ := testEng.getTasksForWorkflow(mustLoad(t, wf.Id))
		m := tasks[0].Messages
		return len(m) > 0 && strings.Contains(m[len(m)-1].Message, "canceled")
	})
}

func mustLoad(t *testing.T, id uuid.UUID) *model.Workflow {
	t.Helper()
	w, err := testEng.loadWorkflow(id)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// parent: first -> sub{ c1 -> c2(gate) } -> last
func submitTree(t *testing.T, prefix string, c2 map[string]any) (*model.Workflow, uuid.UUID) {
	t.Helper()
	wf := model.Workflow{Name: prefix, Class: workflowTestingClass, Tasks: []model.Task{
		{Key: prefix + "-first", Executor: flakyExec, Payload: flakyPayload{}},
		{Key: prefix + "-sub", Executor: model.WorkflowExecutor, DependsOn: []string{prefix + "-first"},
			Payload: inlineChild(
				map[string]any{"key": prefix + "-c1", "executor": string(flakyExec), "payload": map[string]any{}},
				c2)},
		{Key: prefix + "-last", Executor: flakyExec, DependsOn: []string{prefix + "-sub"}, Payload: flakyPayload{}}}}
	submit(t, &wf)
	loaded := mustLoad(t, wf.Id)
	tasks, _ := testEng.getTasksForWorkflow(loaded)
	for _, id := range childWorkflowIDs(tasks) {
		return &wf, id
	}
	t.Fatal("no sub-workflow")
	return nil, uuid.Nil
}

// Canceling a workflow cancels the sub-workflow it is running, resuming it
// picks both up again, and nothing that succeeded runs twice.
func TestCancelAndResumeAcrossSubWorkflows(t *testing.T) {
	g := newGate("tree-c2")
	c2 := gateTask("tree-c2", "tree-c1")
	parent, child := submitTree(t, "tree", c2)
	g.waitStarted(t)

	// a sub-workflow is controlled through its parent only
	if _, err := testEng.CancelWorkflow(child); interlocutor.KindOf(err) != interlocutor.KindConflict {
		t.Errorf("cancel of a sub-workflow on its own: %v", err)
	}
	if _, err := testEng.PauseWorkflow(child); interlocutor.KindOf(err) != interlocutor.KindConflict {
		t.Errorf("pause of a sub-workflow on its own: %v", err)
	}
	if _, err := testEng.ResetWorkflow(child); interlocutor.KindOf(err) != interlocutor.KindConflict {
		t.Errorf("reset of a sub-workflow on its own: %v", err)
	}

	if _, err := testEng.CancelWorkflow(parent.Id); err != nil {
		t.Fatal(err)
	}
	if got := wfStatus(t, child); got != model.StatusCanceled {
		t.Errorf("the running sub-workflow is %s, want Canceled", got)
	}
	g.release()
	waitFor(t, "c2 to finish", 10*time.Second, func() bool {
		return statuses(t, child)["tree-c2"] == model.StatusSucceeded
	})
	stays(t, parent.Id, model.StatusCanceled, 500*time.Millisecond)
	if got := wfStatus(t, child); got != model.StatusCanceled {
		t.Errorf("sub-workflow became %s after the cancel", got)
	}
	if flakyCount("tree-last") != 0 {
		t.Error("a task after the sub-workflow started although the workflow was canceled")
	}

	if _, err := testEng.ResumeWorkflow(parent.Id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, parent.Id, model.StatusSucceeded, 10*time.Second)
	if got := wfStatus(t, child); got != model.StatusSucceeded {
		t.Errorf("sub-workflow ended %s", got)
	}
	for _, key := range []string{"tree-first", "tree-c1", "tree-last"} {
		if n := flakyCount(key); n != 1 {
			t.Errorf("%s ran %d times, want 1 (it succeeded before and after)", key, n)
		}
	}
}

// Resuming a workflow whose sub-workflow failed re-runs what failed inside the
// sub-workflow, not just the parent's task (which would fail at once again).
func TestResumeRestoresAFailedSubWorkflow(t *testing.T) {
	flakyHealed.Store(false)
	defer flakyHealed.Store(false)
	bad := map[string]any{"key": "subfail-c2", "executor": string(flakyExec), "dependsOn": []string{"subfail-c1"},
		"payload": map[string]any{"failTimes": -1}, "retry": map[string]any{"maxAttempts": 1}}
	parent, child := submitTree(t, "subfail", bad)
	waitForWorkflow(t, parent.Id)
	if got := wfStatus(t, parent.Id); got != model.StatusHardFailed {
		t.Fatalf("parent %s, want Failed", got)
	}
	if got := wfStatus(t, child); got != model.StatusHardFailed {
		t.Fatalf("sub-workflow %s, want Failed", got)
	}

	flakyHealed.Store(true)
	if _, err := testEng.ResumeWorkflow(parent.Id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, parent.Id, model.StatusSucceeded, 10*time.Second)
	if got := wfStatus(t, child); got != model.StatusSucceeded {
		t.Errorf("sub-workflow ended %s", got)
	}
	if n := flakyCount("subfail-c1"); n != 1 {
		t.Errorf("c1 succeeded the first time and ran %d times", n)
	}
	if n := flakyCount("subfail-c2"); n != 2 {
		t.Errorf("c2 ran %d times, want 2 (the failure, then the resume)", n)
	}
}

// Reset re-runs everything, sub-workflows included.
func TestResetRerunsSubWorkflows(t *testing.T) {
	flakyHealed.Store(true)
	defer flakyHealed.Store(false)
	ok := map[string]any{"key": "subreset-c2", "executor": string(flakyExec), "dependsOn": []string{"subreset-c1"},
		"payload": map[string]any{}}
	parent, child := submitTree(t, "subreset", ok)
	waitStatus(t, parent.Id, model.StatusSucceeded, 10*time.Second)
	if _, err := testEng.ResetWorkflow(parent.Id); err != nil {
		t.Fatal(err)
	}
	if got := wfStatus(t, child); got != model.StatusPaused && got != model.StatusRunning && got != model.StatusSucceeded {
		t.Errorf("sub-workflow after reset: %s", got)
	}
	waitFor(t, "the second run to finish", 10*time.Second, func() bool {
		return flakyCount("subreset-last") == 2 && wfStatus(t, parent.Id) == model.StatusSucceeded
	})
	for _, key := range []string{"subreset-first", "subreset-c1", "subreset-c2", "subreset-last"} {
		if n := flakyCount(key); n != 2 {
			t.Errorf("%s ran %d times, want 2", key, n)
		}
	}
	if got := wfStatus(t, child); got != model.StatusSucceeded {
		t.Errorf("sub-workflow ended %s", got)
	}
}

// What a client sends cannot point at records that already exist.
func TestSubmissionNeverAdoptsExistingRecords(t *testing.T) {
	victim := model.Workflow{Name: "victim", Class: "nobody", Status: model.StatusPaused, Data: model.DataMap{"secret": 1},
		Tasks: []model.Task{{Key: "victim-task", Executor: flakyExec, Payload: flakyPayload{}, Data: model.DataMap{"s": 2}}}}
	if err := testEng.CreateWorkflow(&victim); err != nil {
		t.Fatal(err)
	}
	stored := mustLoad(t, victim.Id)
	vTask, _ := testEng.loadTask(stored.TaskIds[0])

	attacker := model.Workflow{Name: "attacker", Class: "nobody", Status: model.StatusPaused,
		TaskIds: stored.TaskIds, DataId: stored.DataId,
		Tasks: []model.Task{{Id: vTask.Id, OutputDataId: vTask.OutputDataId, WorkflowId: victim.Id,
			Key: "attacker-task", Executor: flakyExec, Payload: flakyPayload{}}}}
	if err := testEng.CreateWorkflow(&attacker); err != nil {
		t.Fatal(err)
	}
	mine := mustLoad(t, attacker.Id)
	if len(mine.TaskIds) != 1 || mine.TaskIds[0] == vTask.Id || mine.DataId == stored.DataId {
		t.Errorf("the new workflow adopted existing records: %+v", mine)
	}
	if after, _ := testEng.loadTask(vTask.Id); after.Key != "victim-task" || after.WorkflowId != victim.Id ||
		after.OutputDataId != vTask.OutputDataId {
		t.Errorf("an existing task was changed: %+v", after)
	}
	if d, err := testEng.loadData(stored.DataId); err != nil || d.D["secret"] == nil {
		t.Errorf("existing workflow data was changed: %+v %v", d, err)
	}

	// a Workflow task cannot name an existing workflow; it must define one
	for name, payload := range map[string]any{
		"by id":       map[string]any{"workflowId": victim.Id.String()},
		"by typed id": ChildWorkflowPayload{WorkflowId: victim.Id},
		"empty":       nil,
		"no workflow": map[string]any{},
		"both":        map[string]any{"workflowId": victim.Id.String(), "workflow": map[string]any{"name": "x", "tasks": []any{okTask("adopt-a")}}},
	} {
		w := model.Workflow{Name: "adopt", Class: "nobody", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: payload}}}
		if err := testEng.CreateWorkflow(&w); err == nil {
			t.Errorf("%s: a Workflow task referring to an existing workflow was accepted", name)
		}
	}
	// and a new task cannot start in any state but Ready
	w := model.Workflow{Name: "presucceeded", Class: "nobody", Tasks: []model.Task{
		{Key: "x", Executor: flakyExec, Status: model.StatusSucceeded}}}
	if err := testEng.CreateWorkflow(&w); err == nil {
		t.Error("a task created already Succeeded was accepted")
	}
}

// Canceling a workflow before its sub-workflow ever started, then resuming it,
// must bring the sub-workflow back too (the task never ran, but the child was
// canceled along with it).
func TestResumeAfterCancelBeforeStart(t *testing.T) {
	wf := model.Workflow{Name: "cancel-before-start", Class: workflowTestingClass, Status: model.StatusPaused,
		Tasks: []model.Task{
			{Key: "early-sub", Executor: model.WorkflowExecutor, Payload: inlineChild(
				map[string]any{"key": "early-c1", "executor": string(flakyExec), "payload": map[string]any{}})}}}
	if err := testEng.CreateWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	tasks, _ := testEng.getTasksForWorkflow(mustLoad(t, wf.Id))
	child := childWorkflowIDs(tasks)[0]

	if _, err := testEng.CancelWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	if got := wfStatus(t, child); got != model.StatusCanceled {
		t.Fatalf("the sub-workflow is %s after its parent was canceled", got)
	}
	if _, err := testEng.ResumeWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, wf.Id, model.StatusSucceeded, 10*time.Second)
	if got := wfStatus(t, child); got != model.StatusSucceeded {
		t.Errorf("sub-workflow ended %s", got)
	}
	if flakyCount("early-c1") != 1 {
		t.Errorf("the sub-workflow's task ran %d times", flakyCount("early-c1"))
	}
}
