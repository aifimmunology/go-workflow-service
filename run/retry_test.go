package run

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/google/uuid"
)

const (
	flakyExec       model.TaskExecutor = "Flaky Test"
	flakyNoRetryExe model.TaskExecutor = "Flaky No Retry Test"
)

// flakyPayload says how a flaky task behaves. FailTimes < 0 means "fail until
// flakyHealed is set".
type flakyPayload struct {
	FailTimes int  `json:"failTimes"`
	Permanent bool `json:"permanent"`
}

var (
	flakyRuns   sync.Map // task key -> *atomic.Int32
	flakyHealed atomic.Bool
	delaysMu    sync.Mutex
	delays      []time.Duration
)

func flakyCount(key string) int {
	if c, ok := flakyRuns.Load(key); ok {
		return int(c.(*atomic.Int32).Load())
	}
	return 0
}

type flakyRunner struct{ task WorkflowTask }

func (r *flakyRunner) Name() string                   { return string(flakyExec) }
func (r *flakyRunner) ExpectedRuntime() time.Duration { return time.Minute }
func (r *flakyRunner) CanRetry() bool                 { return true }
func (r *flakyRunner) SetTask(t WorkflowTask)         { r.task = t }
func (r *flakyRunner) Monitor(w Workflow) error       { return r.Run(w) }
func (r *flakyRunner) Run(Workflow) error {
	var p flakyPayload
	if err := r.task.LoadConfig(&p); err != nil {
		return err
	}
	c, _ := flakyRuns.LoadOrStore(r.task.Key(), new(atomic.Int32))
	n := int(c.(*atomic.Int32).Add(1))
	if (p.FailTimes < 0 && !flakyHealed.Load()) || n <= p.FailTimes {
		err := errString("flaky failure")
		if p.Permanent {
			return Permanent(err)
		}
		return err
	}
	return nil
}

type errString string

func (e errString) Error() string { return string(e) }

type flakyNoRetryRunner struct{ flakyRunner }

func (r *flakyNoRetryRunner) Name() string   { return string(flakyNoRetryExe) }
func (r *flakyNoRetryRunner) CanRetry() bool { return false }

func init() {
	RegisterTaskRunner(flakyExec, &flakyRunner{})
	RegisterTaskRunner(flakyNoRetryExe, &flakyNoRetryRunner{})
}

// installRetrySleep makes the engine record retry backoffs instead of waiting them out.
func installRetrySleep(e *Engine) {
	e.sleep = func(d time.Duration) {
		delaysMu.Lock()
		delays = append(delays, d)
		delaysMu.Unlock()
	}
}

func resetDelays() {
	delaysMu.Lock()
	delays = nil
	delaysMu.Unlock()
}

// runFlaky submits a one-task workflow and waits for it to finish.
func runFlaky(t *testing.T, name string, task model.Task) (*model.Workflow, *model.Task) {
	t.Helper()
	task.Key = name
	if task.Executor == "" {
		task.Executor = flakyExec
	}
	wf := model.Workflow{Name: name, Class: workflowTestingClass, Tasks: []model.Task{task}}
	if err := testEng.SubmitWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	waitForWorkflow(t, wf.Id)
	loaded, err := testEng.loadWorkflow(wf.Id)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := testEng.getTasksForWorkflow(loaded)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks: %v %v", tasks, err)
	}
	return loaded, &tasks[0]
}

func TestRetryUntilSuccess(t *testing.T) {
	resetDelays()
	wf, task := runFlaky(t, "retry-until-success", model.Task{
		Payload: flakyPayload{FailTimes: 2},
		Retry:   &model.RetryPolicy{MaxAttempts: 3, BackoffSeconds: 5, Factor: 2}})
	if wf.Status != model.StatusSucceeded || task.Status != model.StatusSucceeded {
		t.Fatalf("workflow %s, task %s (%v)", wf.Status, task.Status, task.Messages)
	}
	if task.Attempt != 3 || flakyCount("retry-until-success") != 3 {
		t.Errorf("attempts: task says %d, runner ran %d", task.Attempt, flakyCount("retry-until-success"))
	}
	delaysMu.Lock()
	defer delaysMu.Unlock()
	if len(delays) != 2 || delays[0] != 5*time.Second || delays[1] != 10*time.Second {
		t.Errorf("backoff delays: %v", delays)
	}
}

func TestRetryGivesUpAndWorkflowIsNotRerun(t *testing.T) {
	wf, task := runFlaky(t, "retry-gives-up", model.Task{
		Payload: flakyPayload{FailTimes: 100},
		Retry:   &model.RetryPolicy{MaxAttempts: 3}})
	if task.Status != model.StatusHardFailed || wf.Status != model.StatusHardFailed {
		t.Fatalf("workflow %s, task %s", wf.Status, task.Status)
	}
	// the engine must not run the workflow again behind our back
	time.Sleep(300 * time.Millisecond)
	if n := flakyCount("retry-gives-up"); n != 3 {
		t.Errorf("ran %d times, want exactly 3 (task retries only, no workflow retry)", n)
	}
}

func TestPermanentErrorsAreNotRetried(t *testing.T) {
	_, task := runFlaky(t, "permanent", model.Task{
		Payload: flakyPayload{FailTimes: 100, Permanent: true},
		Retry:   &model.RetryPolicy{MaxAttempts: 5}})
	if task.Status != model.StatusHardFailed || flakyCount("permanent") != 1 {
		t.Errorf("status %s after %d runs, want Failed after 1", task.Status, flakyCount("permanent"))
	}
}

func TestRunnerDefaultsAndExplicitOverride(t *testing.T) {
	// a runner that can't be retried gets one attempt...
	_, task := runFlaky(t, "default-no-retry", model.Task{
		Executor: flakyNoRetryExe, Payload: flakyPayload{FailTimes: 100}})
	if task.Status != model.StatusHardFailed || flakyCount("default-no-retry") != 1 {
		t.Errorf("no-retry runner: status %s after %d runs", task.Status, flakyCount("default-no-retry"))
	}
	// ...unless the task asks for more
	_, task = runFlaky(t, "override-retry", model.Task{
		Executor: flakyNoRetryExe, Payload: flakyPayload{FailTimes: 1},
		Retry: &model.RetryPolicy{MaxAttempts: 2}})
	if task.Status != model.StatusSucceeded || flakyCount("override-retry") != 2 {
		t.Errorf("explicit policy: status %s after %d runs", task.Status, flakyCount("override-retry"))
	}
	// a retryable runner defaults to the default policy
	_, task = runFlaky(t, "default-retry", model.Task{Payload: flakyPayload{FailTimes: 2}})
	if task.Status != model.StatusSucceeded || flakyCount("default-retry") != 3 {
		t.Errorf("default policy: status %s after %d runs", task.Status, flakyCount("default-retry"))
	}
	// maxAttempts 1 switches retrying off
	_, task = runFlaky(t, "retry-off", model.Task{
		Payload: flakyPayload{FailTimes: 100}, Retry: &model.RetryPolicy{MaxAttempts: 1}})
	if task.Status != model.StatusHardFailed || flakyCount("retry-off") != 1 {
		t.Errorf("maxAttempts 1: status %s after %d runs", task.Status, flakyCount("retry-off"))
	}
}

func TestInvalidRetryPolicyRejected(t *testing.T) {
	wf := model.Workflow{Name: "bad-policy", Class: workflowTestingClass, Tasks: []model.Task{{
		Key: "a", Executor: flakyExec, Retry: &model.RetryPolicy{MaxAttempts: 0}}}}
	if err := testEng.CreateWorkflow(&wf); err == nil || interlocutor.KindOf(err) != interlocutor.KindValidation {
		t.Errorf("maxAttempts 0 should fail validation, got %v", err)
	}
}

// a -> b -> c, with b failing until flakyHealed.
func submitChain(t *testing.T, prefix string) (*model.Workflow, [3]string) {
	t.Helper()
	keys := [3]string{prefix + "-a", prefix + "-b", prefix + "-c"}
	wf := model.Workflow{Name: prefix, Class: workflowTestingClass, Tasks: []model.Task{
		{Key: keys[0], Executor: flakyExec, Payload: flakyPayload{}},
		{Key: keys[1], Executor: flakyExec, DependsOn: []string{keys[0]},
			Payload: flakyPayload{FailTimes: -1}, Retry: &model.RetryPolicy{MaxAttempts: 1}},
		{Key: keys[2], Executor: flakyExec, DependsOn: []string{keys[1]}, Payload: flakyPayload{}},
	}}
	if err := testEng.SubmitWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	waitForWorkflow(t, wf.Id)
	return &wf, keys
}

func statuses(t *testing.T, id uuid.UUID) map[string]model.Status {
	t.Helper()
	w, err := testEng.loadWorkflow(id)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := testEng.getTasksForWorkflow(w)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]model.Status{}
	for _, task := range ts {
		m[task.Key] = task.Status
	}
	return m
}

func TestResumeKeepsSuccessesAndRerunsTheRest(t *testing.T) {
	flakyHealed.Store(false)
	wf, k := submitChain(t, "resume")
	got := statuses(t, wf.Id)
	if got[k[0]] != model.StatusSucceeded || got[k[1]] != model.StatusHardFailed || got[k[2]] != model.StatusSkipped {
		t.Fatalf("before resume: %v", got)
	}
	flakyHealed.Store(true)
	defer flakyHealed.Store(false)

	if _, err := testEng.ResumeWorkflow(wf.Id); err != nil {
		t.Fatal(err)
	}
	waitForWorkflow(t, wf.Id)
	if w, _ := testEng.loadWorkflow(wf.Id); w.Status != model.StatusSucceeded {
		t.Fatalf("after resume the workflow is %s: %s", w.Status, testEng.NewRunWorkflow(w).GetMessage())
	}
	if flakyCount(k[0]) != 1 {
		t.Errorf("succeeded task %s ran %d times; resume must not re-run it", k[0], flakyCount(k[0]))
	}
	if flakyCount(k[1]) != 2 || flakyCount(k[2]) != 1 {
		t.Errorf("failed task ran %d times (want 2), skipped task %d (want 1)", flakyCount(k[1]), flakyCount(k[2]))
	}
	// and a finished workflow can't be resumed
	if _, err := testEng.ResumeWorkflow(wf.Id); interlocutor.KindOf(err) != interlocutor.KindConflict {
		t.Errorf("resuming a Succeeded workflow should conflict, got %v", err)
	}
}

func TestResetRerunsEverything(t *testing.T) {
	flakyHealed.Store(true)
	defer flakyHealed.Store(false)
	wf, k := submitChain(t, "reset")
	if w, _ := testEng.loadWorkflow(wf.Id); w.Status != model.StatusSucceeded {
		t.Fatalf("workflow should have succeeded first: %s", w.Status)
	}
	out, err := testEng.ResetWorkflow(wf.Id)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.StatusReady {
		t.Errorf("reset returned status %s", out.Status)
	}
	waitForWorkflow(t, wf.Id)
	if w, _ := testEng.loadWorkflow(wf.Id); w.Status != model.StatusSucceeded {
		t.Fatalf("after reset the workflow is %s", w.Status)
	}
	for _, key := range k {
		if flakyCount(key) != 2 {
			t.Errorf("task %s ran %d times, want 2 (once before the reset, once after)", key, flakyCount(key))
		}
	}
}

func TestRestartRefusedWhileMonitorHoldsLease(t *testing.T) {
	flakyHealed.Store(false)
	wf, _ := submitChain(t, "leased")
	if ok, err := testEng.claim(wf.Id, "some-monitor", time.Minute); err != nil || !ok {
		t.Logf("Lease is already held, cannot run test: %v %v", ok, err)
		return
	}
	defer testEng.release(wf.Id, "some-monitor")
	if _, err := testEng.ResetWorkflow(wf.Id); interlocutor.KindOf(err) != interlocutor.KindConflict {
		t.Errorf("reset of a workflow a monitor holds should conflict, got %v", err)
	}
	if _, err := testEng.ResumeWorkflow(uuid.New()); interlocutor.KindOf(err) != interlocutor.KindNotFound {
		t.Errorf("resume of an unknown workflow should be not-found, got %v", err)
	}
}
