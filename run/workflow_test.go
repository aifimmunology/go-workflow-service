package run

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"

	"github.com/google/uuid"
)

// gatedWaitExec holds its workflow Running until a test releases it, so that
// assertions about "a workflow that is running" cannot lose a race with a
// workflow that finishes in ten milliseconds.
const gatedWaitExec model.TaskExecutor = "GatedWait"

var taskGate = make(chan struct{})

type gatedWaitRunner struct{ task WorkflowTask }

func (g *gatedWaitRunner) Name() string                   { return string(gatedWaitExec) }
func (g *gatedWaitRunner) ExpectedRuntime() time.Duration { return taskTime }
func (g *gatedWaitRunner) CanRetry() bool                 { return false }
func (g *gatedWaitRunner) SetTask(t WorkflowTask)         { g.task = t }
func (g *gatedWaitRunner) Monitor(w Workflow) error       { return g.Run(w) }
func (g *gatedWaitRunner) Run(Workflow) error             { <-taskGate; return nil }

func init() { RegisterTaskRunner(gatedWaitExec, &gatedWaitRunner{}) }

// waitCache waits for the monitor to start monitoring a workflow. Submitting
// and the polling loop both try to claim a new workflow; whichever loses
// returns at once, so the winner's cache entry can appear a moment after
// SubmitWorkflow returns.
func waitCache(id string) bool {
	for i := 0; i < 200; i++ {
		if testEng.defaultMonitor().hasCache(id) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// waitNoCache waits for the monitor to drop a finished workflow. The status
// is written before the monitor learns the run ended, so the entry goes a
// moment after the workflow reports itself finished.
func waitNoCache(id string) bool {
	for i := 0; i < 200; i++ {
		if !testEng.defaultMonitor().hasCache(id) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

const (
	waitTaskExec           model.TaskExecutor = "WaitTask"
	setTaskDataExec        model.TaskExecutor = "Seting Task Data"
	copyTaskDataExec       model.TaskExecutor = "Copying Task Data"
	setWorkflowDataExec    model.TaskExecutor = "Seting Workflow Data"
	copyTaskDataToWkflExec model.TaskExecutor = "Copying Task Data To Workflow"
	retryTaskExec          model.TaskExecutor = "Retry Task"

	workflowTestingClass = "Workflow Testing"

	successfulWorkflow     = "Successful Workflow"
	dependentWorkflow      = "Dependent Workflow"
	failingWorkflow        = "Failing Workflow"
	noDependenciesWorkflow = "No Dependencies Workflow"

	randoKey            = "someStuff"
	randoVal            = "someData"
	keySetByTask        = "taskKey"
	valueSetByTask      = "potatoes"
	waitKey             = "Wait"
	retryKey            = "Retry"
	copyKey             = "Copy"
	copyTaskToWkflKey   = "Copy Task Data to Workflow"
	setTaskDataKey      = "Set Task Data"
	setWkflDataKey      = "Set Workflow Data"
	otherSetTaskDataKey = "Other Set Data Task"
	taskTime            = time.Minute
	sleepDuration       = 4 * time.Second
)

var expectedWorkflowTimes = map[string]time.Duration{
	dependentWorkflow:      4 * taskTime, //five tasks, first two run in parallel
	failingWorkflow:        2 * taskTime, //three tasks, last two in parallel
	successfulWorkflow:     4 * taskTime, //four tasks in sequence
	noDependenciesWorkflow: 1 * taskTime, //kinda self-explanatory
}

type copyTaskDataRunner struct{ task WorkflowTask }

func (s *copyTaskDataRunner) Monitor(workflow Workflow) error {
	return s.Run(workflow)
}

func (copyTaskDataRunner) Name() string {
	return "A Test Task That Copies Data from a Dependent Task"
}

func (copyTaskDataRunner) CanRetry() bool {
	return false
}

func (copyTaskDataRunner) ExpectedRuntime() time.Duration {
	return taskTime
}

func (s *copyTaskDataRunner) Run(workflow Workflow) error {
	log.Main.Info("Task starting", log.D{"task": s.task.Key()})
	defer func() {
		log.Main.Info("Task finished", log.D{"task": s.task.Key()})
	}()
	if len(s.task.DependsOn()) == 0 {
		return fmt.Errorf("task %s didn't depend on anything.", s.task.Key())
	}
	for _, d := range s.task.DependsOn() {
		if t, te := workflow.GetTask(d); te != nil {
			return te
		} else {
			s.task.SetOutput(t.GetOutput())
		}
	}
	return nil
}

func (s *copyTaskDataRunner) SetTask(t WorkflowTask) {
	s.task = t
}

type copyTaskDataToWkflRunner struct{ task WorkflowTask }

func (s *copyTaskDataToWkflRunner) Monitor(workflow Workflow) error {
	return s.Run(workflow)
}

func (copyTaskDataToWkflRunner) Name() string {
	return "A Test Task That Copies Data from a Dependent Task to the Workflow Output"
}

func (copyTaskDataToWkflRunner) CanRetry() bool {
	return false
}

func (copyTaskDataToWkflRunner) ExpectedRuntime() time.Duration {
	return taskTime
}

func (s *copyTaskDataToWkflRunner) Run(workflow Workflow) error {
	log.Main.Info("Task starting", log.D{"task": s.task.Key()})
	defer func() {
		log.Main.Info("Task finished", log.D{"task": s.task.Key()})
	}()
	if len(s.task.DependsOn()) == 0 {
		return fmt.Errorf("task %s didn't have any dependencies", s.task.Key())
	}
	for _, d := range s.task.DependsOn() {
		if t, te := workflow.GetTask(d); te != nil {
			return te
		} else {
			workflow.SetOutput(t.GetOutput())
		}
	}
	return nil
}

func (s *copyTaskDataToWkflRunner) SetTask(t WorkflowTask) {
	s.task = t
}

type setTaskDataRunner struct{ task WorkflowTask }

func (s *setTaskDataRunner) Monitor(workflow Workflow) error {
	return s.Run(workflow)
}

func (setTaskDataRunner) Name() string {
	return "A Test Task That Sets Task Data"
}

func (setTaskDataRunner) CanRetry() bool {
	return false
}

func (setTaskDataRunner) ExpectedRuntime() time.Duration {
	return taskTime
}

func (s *setTaskDataRunner) Run(workflow Workflow) error {
	if p, e := waitTask(s.task); e != nil {
		return e
	} else {
		s.task.SetOutput(p.Data)
		return nil
	}
}

func (s *setTaskDataRunner) SetTask(t WorkflowTask) {
	s.task = t
}

type setWorkflowDataRunner struct{ task WorkflowTask }

func (s *setWorkflowDataRunner) Monitor(workflow Workflow) error {
	return s.Run(workflow)
}

func (setWorkflowDataRunner) Name() string {
	return "A Test Task That Sets Workflow Data"
}

func (setWorkflowDataRunner) CanRetry() bool {
	return false
}

func (setWorkflowDataRunner) ExpectedRuntime() time.Duration {
	return taskTime
}

func (s *setWorkflowDataRunner) Run(workflow Workflow) error {
	if p, e := waitTask(s.task); e != nil {
		return e
	} else {
		workflow.SetOutput(p.Data)
		return nil
	}
}

func (s *setWorkflowDataRunner) SetTask(t WorkflowTask) {
	s.task = t
}

type testTaskPayload struct {
	Data       model.DataMap
	SourceTask string
	Fail       bool
}

type waitTaskRunner struct{ task WorkflowTask }

func (w *waitTaskRunner) Monitor(workflow Workflow) error {
	_, e := waitTask(w.task)
	return e
}

func (waitTaskRunner) Name() string {
	return "A Test Task That Waits Ten Milliseconds"
}

func (waitTaskRunner) CanRetry() bool {
	return false
}

func (waitTaskRunner) ExpectedRuntime() time.Duration {
	return taskTime
}

func (w *waitTaskRunner) Run(workflow Workflow) error {
	_, e := waitTask(w.task)
	return e
}

func (w *waitTaskRunner) SetTask(t WorkflowTask) {
	w.task = t
}

type retryer struct{ task WorkflowTask }

func (r *retryer) Monitor(workflow Workflow) error {
	if _, has := r.task.GetTags()["retried"]; has {
		return nil
	}
	r.task.SetTag("retried", "whatever")
	return fmt.Errorf("You have to retry")
}

func (retryer) Name() string {
	return "A Test Task Only Succeeds if you retry it"
}

func (retryer) CanRetry() bool {
	return true
}

func (retryer) ExpectedRuntime() time.Duration {
	return taskTime
}

func (w *retryer) Run(workflow Workflow) error {
	return w.Monitor(workflow)
}

func (w *retryer) SetTask(t WorkflowTask) {
	w.task = t
}

func TestDependentWorkflow(t *testing.T) {
	otherSetDataKey := "otherDataSetter"
	otherTaskDataKey := "otherData"
	otherTaskDataVal := "otherVal"

	depsWkfl := model.Workflow{
		Name:  dependentWorkflow,
		Class: workflowTestingClass,
		Tasks: []model.Task{
			{
				Key:      setTaskDataKey,
				Executor: setTaskDataExec,
				Payload: testTaskPayload{
					Data: model.DataMap{
						keySetByTask: valueSetByTask},
				},
			},
			{
				Key:      otherSetDataKey,
				Executor: setTaskDataExec,
				Payload: testTaskPayload{
					Data: model.DataMap{
						otherTaskDataKey: otherTaskDataVal},
				},
			},
			{
				Key:       copyKey,
				Executor:  copyTaskDataExec,
				DependsOn: []string{setTaskDataKey},
			},
			{
				Key:       retryKey,
				Executor:  retryTaskExec,
				DependsOn: []string{copyKey},
				Retry:     &model.RetryPolicy{MaxAttempts: 2, BackoffSeconds: 1},
			},
			{
				Key:       copyTaskToWkflKey,
				Executor:  copyTaskDataToWkflExec,
				DependsOn: []string{copyKey, retryKey, otherSetDataKey}}}}

	if e := testEng.SubmitWorkflow(&depsWkfl); e != nil {
		t.Error(e)
	} else {
		waitForWorkflow(t, depsWkfl.Id)
	}

	if loaded, e := testEng.loadWorkflow(depsWkfl.Id); e != nil {
		t.Error(e)
	} else {
		if loaded.Status != model.StatusSucceeded {
			t.Errorf("Workflow %s status was %s. %s",
				loaded.Name,
				loaded.Status,
				testEng.NewRunWorkflow(loaded).GetMessage())
		}
		impl := testEng.NewRunWorkflow(loaded)
		tasks, te := getWorkflowTasks(loaded, false)
		if te != nil {
			t.Error(te)
		}
		for id, task := range tasks {
			s := task.GetStatus(true)
			if s != model.StatusSucceeded {
				t.Errorf("Status of task %s was %s. %s", id, s, task.GetMessage())
			}
		}
		var strVal string
		for _, pair := range [][]string{
			{keySetByTask, valueSetByTask},
			{otherTaskDataKey, otherTaskDataVal}} {

			if e := impl.GetOutput().Get(pair[0], &strVal); e != nil {
				t.Error(e)
			} else if strVal != pair[1] {
				t.Errorf("Workflow should have had %s set to '%s', but it was '%s'",
					pair[0],
					pair[1],
					strVal)
			}
		}
		for _, key := range []string{setTaskDataKey, copyKey} {
			if task, has := tasks[key]; !has {
				t.Error(fmt.Errorf("there was no %s task in the workflow", key))
			} else if oe := task.GetOutput().Get(keySetByTask, &strVal); oe != nil {
				t.Error(oe)
			} else if strVal != valueSetByTask {
				t.Errorf("Task %s output should have had %s set to '%s', but it was '%s'",
					key,
					keySetByTask,
					valueSetByTask,
					strVal)
			}
		}
		testWorkflowTime(&depsWkfl, t)
	}
}

func TestFailingWorkflow(t *testing.T) {
	dontActuallySetKey := "This Task Shouldn't Run"
	dontSetKey := "dontsetme"
	dontSetVal := "I SAID DON'T"
	failWkfl := model.Workflow{
		Name:  failingWorkflow,
		Class: workflowTestingClass,
		Data:  model.DataMap{randoKey: randoVal},
		Tasks: []model.Task{
			{
				Key:      waitKey,
				Executor: waitTaskExec,
				Payload:  testTaskPayload{Fail: true},
			},
			{
				Key:       setTaskDataKey,
				Executor:  setTaskDataExec,
				DependsOn: []string{waitKey},
				Payload: testTaskPayload{
					Data: model.DataMap{
						keySetByTask: valueSetByTask},
				},
				AlwaysRun: true,
			},
			{
				Key:       dontActuallySetKey,
				Executor:  setWorkflowDataExec,
				DependsOn: []string{waitKey},
				Payload: testTaskPayload{
					Data: model.DataMap{
						dontSetKey: dontSetVal}}}}}

	if e := testEng.SubmitWorkflow(&failWkfl); e != nil {
		t.Error(e)
	} else {
		waitForWorkflow(t, failWkfl.Id)
	}
	if loaded, e := testEng.loadWorkflow(failWkfl.Id); e != nil {
		t.Error(e)
	} else {
		if loaded.Status != model.StatusHardFailed {
			t.Errorf("Workflow %s status was %s. %s. It should have failed.",
				loaded.Name,
				loaded.Status,
				testEng.NewRunWorkflow(loaded).GetMessage())
		}
		tasks, te := getWorkflowTasks(loaded, true)
		if te != nil {
			t.Error(te)
		}
		expected := map[string]model.Status{
			waitKey:            model.StatusHardFailed,
			setTaskDataKey:     model.StatusSucceeded,
			dontActuallySetKey: model.StatusSkipped}
		for id, task := range tasks {
			s := task.GetStatus(true)
			if expected[id] != s {
				t.Errorf("Status of task %s was %s, not %s. %s",
					id,
					s,
					expected[id],
					task.GetMessage())
			}
		}

		var strVal string
		if e := loaded.Data.Get(dontSetKey, &strVal); e == nil {
			t.Errorf("%s shouldn't have been set to %s because task %s should have been skipped",
				dontSetKey,
				strVal,
				dontActuallySetKey)
		}

		if task, has := tasks[setTaskDataKey]; !has {
			t.Error(fmt.Errorf("there was no %s task in the workflow", setTaskDataKey))
		} else if oe := task.GetOutput().Get(keySetByTask, &strVal); oe != nil {
			t.Error(oe)
		} else if strVal != valueSetByTask {
			t.Errorf("Task %s output should have had %s set to '%s', but it was '%s'",
				setTaskDataKey,
				keySetByTask,
				valueSetByTask,
				strVal)
		}
		testWorkflowTime(&failWkfl, t)
	}
}

// testEng is the engine every test in this package uses (see TestMain).
var testEng *Engine

func TestMain(m *testing.M) {
	// tests call local httptest servers; the allowlist itself is tested in allowlist_test.go
	os.Setenv(AllowedHostsEnv, "*")
	dir, err := os.MkdirTemp("", "wf-test")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	s, err := store.OpenSQLite(filepath.Join(dir, "test.db"))
	if err != nil {
		panic(err)
	}
	defer s.Close()
	testEng = NewEngine(s)
	testEng.PollInterval = time.Millisecond
	installRetrySleep(testEng)
	//add our test task runners
	type runnerTuple struct {
		e model.TaskExecutor
		r TaskRunner
	}
	tuples := []runnerTuple{
		{e: waitTaskExec, r: &waitTaskRunner{}},
		{e: setTaskDataExec, r: &setTaskDataRunner{}},
		{e: setWorkflowDataExec, r: &setWorkflowDataRunner{}},
		{e: copyTaskDataExec, r: &copyTaskDataRunner{}},
		{e: copyTaskDataToWkflExec, r: &copyTaskDataToWkflRunner{}},
		{e: retryTaskExec, r: &retryer{}},
	}
	for _, t := range tuples {
		testEng.RegisterTaskRunner(t.e, t.r)
	}
	go testEng.RunMonitor(context.Background(), workflowTestingClass)
	//wait for the monitor to come up before we start submitting
	for i := 0; i < 400 && testEng.defaultMonitor() == nil; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	code := m.Run()
	s.Close()
	os.RemoveAll(dir)
	os.Exit(code)
}

func TestMonitorWorkflow(t *testing.T) {
	otherWaitKey := "other wait"
	thirdWaitKey := "third wait"
	aWkfl := model.Workflow{
		Name:  successfulWorkflow,
		Class: workflowTestingClass,
		Data:  model.DataMap{randoKey: randoVal},
		Tasks: []model.Task{
			{
				Key:       "fourth wait",
				Executor:  waitTaskExec,
				DependsOn: []string{waitKey, otherWaitKey, thirdWaitKey},
				Tags:      map[string]string{"id": "This too"},
			},
			{
				Key:       thirdWaitKey,
				Executor:  waitTaskExec,
				DependsOn: []string{waitKey, otherWaitKey},
				Tags:      map[string]string{"id": "This too"},
			},
			{
				Key:       otherWaitKey,
				Executor:  waitTaskExec,
				DependsOn: []string{waitKey},
				Tags:      map[string]string{"id": "This also waits"},
			},
			{
				Key:      waitKey,
				Executor: waitTaskExec,
				Payload:  testTaskPayload{},
				Tags:     map[string]string{"id": "This is a task that waits"},
			},
		}}
	if e := testEng.SubmitWorkflow(&aWkfl); e != nil {
		t.Error(e)
	} else {
		waitForWorkflow(t, aWkfl.Id)
	}
	if loaded, e := testEng.loadWorkflow(aWkfl.Id); e != nil {
		t.Error(e)
	} else {
		if loaded.Status != model.StatusSucceeded {
			t.Errorf("Workflow %s status was %s, not %s. %s",
				loaded.Name,
				loaded.Status,
				model.StatusSucceeded,
				testEng.NewRunWorkflow(loaded).GetMessage())
		}
		//make sure we're not currently monitoring this workflow. We shouldn't be
		if !waitNoCache(loaded.Id.String()) {
			t.Errorf("We're still monitoring workflow %s in status %s even though we should be done",
				loaded.Name,
				loaded.Status)
			return
		}

		//make sure all the tasks succeeded
		if tasks, e := testEng.NewRunWorkflow(loaded).WorkflowTasks(); e != nil {
			t.Error(e)
		} else {
			for _, task := range tasks {
				if task.GetStatus() != model.StatusSucceeded {
					t.Errorf("Task %s status should have been %s, but it was %s",
						task.Key(),
						model.StatusSucceeded,
						task.GetStatus())
				}
			}
		}

		//update the status to running and let it get picked up again
		loaded.Status = model.StatusRunning
		if e := testEng.SaveWorkflow(loaded); e != nil {
			t.Error(e)
		} else if rl, rle := testEng.loadWorkflow(aWkfl.Id); rle != nil {
			t.Error(rle)
		} else if rl.Status != model.StatusRunning {
			t.Errorf("We didn't save the workflow's status. It's %s",
				rl.Status)
		} else {
			waitForWorkflow(t, aWkfl.Id)
		}
	}

	//it should have been picked up and re-run
	if loaded, e := testEng.loadWorkflow(aWkfl.Id); e != nil {
		t.Error(e)
	} else if loaded.Status != model.StatusSucceeded {
		t.Errorf("After re-submit, workflow %s status was %s, not %s. %s",
			loaded.Name,
			loaded.Status,
			model.StatusSucceeded,
			testEng.NewRunWorkflow(loaded).GetMessage())
	}
	testWorkflowTime(&aWkfl, t)
}

func TestSimpleWorkflow(t *testing.T) {
	//a workflow that runs runs several tasks with no dependencies

	nodeps := model.Workflow{
		Name:  noDependenciesWorkflow,
		Class: workflowTestingClass,
		Data:  model.DataMap{randoKey: randoVal},
		Tasks: []model.Task{
			{
				Key:      waitKey,
				Executor: gatedWaitExec,
				Payload:  testTaskPayload{},
			},
			{
				Key:      setTaskDataKey,
				Executor: setTaskDataExec,
				Payload: testTaskPayload{
					Data: model.DataMap{keySetByTask: valueSetByTask}},
			},
			{
				Key:      setWkflDataKey,
				Executor: setWorkflowDataExec,
				Payload: testTaskPayload{
					Data: model.DataMap{keySetByTask: valueSetByTask}}}}}

	if e := testEng.SubmitWorkflow(&nodeps); e != nil {
		t.Error(e)
	} else {
		//there should be an available workflow now
		if w, e := testEng.getAvailableWorkflows(workflowTestingClass); e != nil {
			t.Error(e)
		} else if len(w) == 0 {
			t.Errorf("There should be an available workflow, but there, like wasn't")
		}
		//it should be in the monitor cache
		if !waitCache(nodeps.Id.String()) {
			t.Errorf("Workflow %s should be in the monitor cache, but it's not", nodeps.Id)
		}

		close(taskGate) //the gated task, and so the workflow, may now finish
		waitForWorkflow(t, nodeps.Id)
		if loaded, e := testEng.loadWorkflow(nodeps.Id); e != nil {
			t.Error(e)
		} else {
			//we should no longer be monitoring
			if !waitNoCache(loaded.Id.String()) {
				t.Errorf("Workflow %s should be removed from the monitor cache, but it's still there",
					loaded.Id)
			}
			impl := testEng.NewRunWorkflow(loaded)
			if impl.CreateDate().IsZero() {
				t.Errorf("Create Date for workflow should have been set when it was saved")
			}
			if loaded.Status != model.StatusSucceeded {
				t.Errorf("Workflow %s status was %s. %s",
					loaded.Name,
					loaded.Status,
					testEng.NewRunWorkflow(loaded).GetMessage())
			}
			tasks, te := getWorkflowTasks(loaded, false)
			if te != nil {
				t.Error(te)
			}
			for id, task := range tasks {
				s := task.GetStatus(true)
				if s != model.StatusSucceeded {
					t.Errorf("Status of task %s was %s. %s", id, s, task.GetMessage())
				}
			}
			var strVal string
			for _, pair := range [][]string{
				{keySetByTask, valueSetByTask},
				{randoKey, randoVal}} {
				if e := impl.GetOutput().Get(pair[0], &strVal); e != nil {
					t.Error(e)
				} else if strVal != pair[1] {
					t.Errorf("Workflow should have had %s set to '%s', but it was '%s'",
						pair[0],
						pair[1],
						strVal)
				}
			}
			if task, has := tasks[setTaskDataKey]; !has {
				t.Error(fmt.Errorf("there was no %s task in the workflow", setTaskDataKey))
			} else if oe := task.GetOutput().Get(keySetByTask, &strVal); oe != nil {
				t.Error(oe)
			} else if strVal != valueSetByTask {
				t.Errorf("Task %s output should have had %s set to '%s', but it was '%s'",
					setTaskDataKey,
					keySetByTask,
					valueSetByTask,
					strVal)
			}
		}
		testWorkflowTime(&nodeps, t)
	}
}

func getWorkflowTasks(wkfl *model.Workflow, hasProc bool) (map[string]WorkflowTask, error) {
	m := map[string]WorkflowTask{}
	tasks, e := testEng.NewRunWorkflow(wkfl).WorkflowTasks()
	if e != nil {
		return nil, e
	}
	for _, t := range tasks {
		if _, saw := m[t.Key()]; saw {
			return nil, fmt.Errorf("saw task id %s twice in workflow tasks", t.Key())
		}
		m[t.Key()] = t
	}
	return m, nil
}

func waitTask(task WorkflowTask) (*testTaskPayload, error) {
	log.Main.Info("Task starting", log.D{"task": task.Key()})
	defer func() {
		log.Main.Info("Task finished", log.D{"task": task.Key()})
	}()
	time.Sleep(10 * time.Millisecond)
	t := testTaskPayload{}
	if e := task.LoadConfig(&t); e != nil {
		return nil, e
	} else if t.Fail {
		return nil, fmt.Errorf("i failed this task because you told me to")
	}
	return &t, nil
}

func testWorkflowTime(w *model.Workflow, t *testing.T) {
	wft := testEng.CalculateExpectedWorkflowRuntime(w.Id)
	expTime := expectedWorkflowTimes[w.Name]
	if wft != expTime {
		t.Errorf("Expected workflow runtime of %s was %d minutes (I thought it should be %d)",
			w.Name,
			int(wft.Minutes()),
			int(expTime.Minutes()))
	}
	if tasks, e := getWorkflowTasks(w, false); e != nil {
		t.Error(e)
	} else {
		for _, task := range tasks {
			if task.StartTime().IsZero() {
				t.Errorf("Task %s for workflow %s had no start time", w.Name, task.Key())
			} else if task.EndTime().IsZero() {
				t.Errorf("Task %s for workflow %s had no end time", w.Name, task.Key())
			} else {
				actualTime := task.EndTime().Sub(task.StartTime())
				if actualTime < 0 {
					t.Errorf("Task %s for workflow %s had end time %s before start time %s",
						task.Key(),
						w.Name,
						task.EndTime().Format(time.RFC3339),
						task.StartTime().Format(time.RFC3339))
				} else if actualTime > task.ExpectedDuration() {
					t.Errorf("Task %s for workflow %s took %d milliseconds, expected duration was %d",
						task.Key(),
						w.Name,
						int(actualTime.Milliseconds()),
						int(task.ExpectedDuration().Milliseconds()))
				}
			}
		}
	}
}

func waitForWorkflow(t *testing.T, wkflId uuid.UUID) {
	timeout := time.After(5 * time.Second)
	for {
		if w, e := testEng.GetWorkflow(wkflId); e != nil {
			t.Errorf("Couldn't load workflow to check for completion: %s", e.Error())
			return
		} else if w.Finished() {
			return
		}
		time.Sleep(10 * time.Millisecond)
		select {
		case <-timeout:
			t.Errorf("Workflow %s timed out after 5 seconds", wkflId)
			return
		default:
			//NOOP
		}
	}
}
