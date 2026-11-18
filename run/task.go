package run

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const WorkflowTaskDataClass string = "TaskOutputData"

// defaultRunners are the executors every new Engine starts with: the core ones,
// plus whatever contrib packages register from their init (the way database
// drivers register with database/sql). An Engine copies this when it is made;
// use Engine.RegisterTaskRunner to add one to a single engine.
var (
	registryMu     sync.Mutex
	defaultRunners = map[model.TaskExecutor]reflect.Type{
		model.HTTPExecutor:       reflect.TypeFor[*httpTaskRunner](),
		model.HTTPPollerExecutor: reflect.TypeFor[*httpPollerTaskRunner](),
		model.WorkflowExecutor:   reflect.TypeFor[*workflowEngineTaskRunner](),
	}
)

// The basis of a workflow task
type WorkflowTask interface {
	Runner() (TaskRunner, error)
	GetId() string
	Key() string
	LoadConfig(any) error
	DependsOn() []string
	Timeout() int
	GetStatus(...bool) model.Status
	GetMessage() string
	GetMessages() []model.WorkflowMessage
	SetStatus(model.Status)
	SetMessage(string)
	AlwaysRun() bool
	CanFail() bool
	GetOutput() model.DataMap
	SetOutput(model.DataMap)
	GetTags() map[string]string
	SetTag(string, string)
	Attempt() int
	SetAttempt(int)
	RetryPolicy() *model.RetryPolicy
	StartTime() time.Time
	EndTime() time.Time
	ExpectedDuration() time.Duration
	SetPayload(any)
	IsChildWorkflow() bool
	ChildWorkflowId() (uuid.UUID, error)
	Save()
}

type workflowTaskImpl struct {
	Task *model.Task `json:"task"`
	Data *model.Data `json:"data"`

	eng *Engine // where this task is stored

	monitorID string // for messages: which monitor ran this

	// A task is touched by its own goroutine, its workflow's other tasks (when
	// they read each other's output for template variables) and the workflow
	// itself, so all access goes through mu. Exported methods lock; the
	// *Locked helpers assume it is held.
	mu sync.Mutex
}

// MarshalJSON snapshots the task under its lock.
func (t *workflowTaskImpl) MarshalJSON() ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	type plain struct {
		Task *model.Task `json:"task"`
		Data *model.Data `json:"data"`
	}
	return json.Marshal(plain{t.Task, t.Data})
}

func (t *workflowTaskImpl) Attempt() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.Attempt
}

func (t *workflowTaskImpl) SetAttempt(n int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Task.Attempt = n
	t.saveLocked()
}

// RetryPolicy is the policy the task itself sets, or nil.
func (t *workflowTaskImpl) RetryPolicy() *model.RetryPolicy {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Task.Retry == nil {
		return nil
	}
	p := *t.Task.Retry
	return &p
}

func (t *workflowTaskImpl) AlwaysRun() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.AlwaysRun
}

func (t *workflowTaskImpl) CanFail() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.CanFail
}

func (t *workflowTaskImpl) ChildWorkflowId() (uuid.UUID, error) {
	p := ChildWorkflowPayload{}
	if e := t.LoadConfig(&p); e != nil {
		return uuid.Nil, e
	} else if p.WorkflowId == uuid.Nil {
		return uuid.Nil, fmt.Errorf("no workflow id found in payload, task is not a child workflow")
	} else {
		return p.WorkflowId, nil
	}
}

func (t *workflowTaskImpl) DependsOn() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.Task.DependsOn)
}

func (t *workflowTaskImpl) EndTime() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.EndTime
}

func (t *workflowTaskImpl) ExpectedDuration() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return time.Duration(t.Task.ExpectedRunMinutes) * time.Minute
}

func (t *workflowTaskImpl) GetId() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.Id.String()
}

func (t *workflowTaskImpl) GetMessage() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.Task.Messages) > 0 {
		return t.Task.Messages[len(t.Task.Messages)-1].Message
	}
	return "I have nothing to tell you"
}

func (t *workflowTaskImpl) GetMessages() []model.WorkflowMessage {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.Task.Messages)
}

func (t *workflowTaskImpl) GetOutput() model.DataMap {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.outputLocked())
}

// outputLocked loads the output data if needed and returns the live map.
func (t *workflowTaskImpl) outputLocked() model.DataMap {
	if t.Data == nil {
		if t.Task.OutputDataId == uuid.Nil {
			t.Data = &model.Data{Class: WorkflowTaskDataClass, D: model.DataMap{}}
		} else if d, e := t.eng.loadData(t.Task.OutputDataId); e != nil {
			log.Main.Error("Failed to load data for task.", log.D{"error": e.Error(), "task": t.Task.Id.String()})
			t.Data = &model.Data{Class: WorkflowTaskDataClass, D: model.DataMap{}}
		} else {
			t.Data = d
		}
	}
	if t.Data.D == nil {
		t.Data.D = model.DataMap{}
	}
	return t.Data.D
}

func (t *workflowTaskImpl) GetStatus(reload ...bool) model.Status {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(reload) > 0 && reload[0] {
		t.reloadLocked()
	}
	return t.Task.Status
}

func (t *workflowTaskImpl) GetTags() map[string]string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Task.Tags == nil {
		return map[string]string{}
	}
	return maps.Clone(t.Task.Tags)
}

func (t *workflowTaskImpl) IsChildWorkflow() bool {
	if _, e := t.ChildWorkflowId(); e == nil {
		return true
	}
	return false
}

func (t *workflowTaskImpl) Key() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.Key
}

// load task should take the task payload and load into the delivered object
// e.g. argo workflow, cloudrun service spec
func (t *workflowTaskImpl) LoadConfig(target any) error {
	t.mu.Lock()
	payload := t.Task.Payload
	t.mu.Unlock()
	if b, e := json.Marshal(payload); e != nil {
		return fmt.Errorf("could not mashal payload %v into bytes. %s", payload, e.Error())
	} else if je := json.Unmarshal(b, target); je != nil {
		return fmt.Errorf("could not marshal %s into target of type %T. %s", string(b), target, je.Error())
	}
	return nil
}

func (t *workflowTaskImpl) Payload() any {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.Payload
}

func (t *workflowTaskImpl) Runner() (TaskRunner, error) {
	t.mu.Lock()
	key, exec, task := t.Task.Key, t.Task.Executor, t.Task
	t.mu.Unlock()
	if exec == "" {
		return nil, fmt.Errorf("task executor for %s was not set", key)
	}
	runner, e := t.eng.getTaskRunner(task)
	if e != nil {
		return nil, e
	}
	runner.SetTask(t)
	return runner, nil
}

func (t *workflowTaskImpl) Save() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.saveLocked()
}

func (t *workflowTaskImpl) saveLocked() {
	if id, e := t.eng.saveDataInternal(t.Task.OutputDataId, t.Data); e != nil {
		log.Main.Error("Failed to save task data",
			log.D{"error": e.Error(), "task": t.Task.Id.String(), "key": t.Task.Key})
	} else {
		t.Task.OutputDataId = id
	}
	if e := t.eng.SaveTask(t.Task); e != nil {
		log.Main.Error("Failed to save task", log.D{"error": e.Error(), "task": t.Task.Id, "key": t.Task.Key})
	}
}

func (t *workflowTaskImpl) SetMessage(msg string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reloadLocked()
	t.Task.Messages = append(
		t.Task.Messages,
		model.WorkflowMessage{Message: fmt.Sprintf("%s via monitor %s", msg, t.monitorID), Timestamp: time.Now()},
	)
	t.saveLocked()
}

func (t *workflowTaskImpl) SetOutput(d model.DataMap) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reloadLocked()
	t.outputLocked()
	t.Data.Merge(d)
	t.saveLocked()
}

func (t *workflowTaskImpl) SetPayload(p any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Task.SetPayload(p)
	t.saveLocked()
}

func (t *workflowTaskImpl) SetStatus(status model.Status) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Task.Status != status {
		//if we're starting or ending, set the appropriate timestamps
		if status == model.StatusRunning {
			t.Task.StartTime = time.Now()
			t.Task.EndTime = time.Time{}
		} else if isFinishedStatus(status) {
			now := time.Now()
			if t.Task.StartTime.IsZero() {
				//if we never started, (e.g. we got skipped)
				//set start time to now too
				t.Task.StartTime = now
			}
			t.Task.EndTime = now
		}
	}
	t.Task.Status = status
	t.saveLocked()
}

func (t *workflowTaskImpl) SetTag(k, v string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Task.Tags == nil {
		t.Task.Tags = map[string]string{}
	}
	t.Task.Tags[k] = v
	t.saveLocked()
}

func (t *workflowTaskImpl) StartTime() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.Task.StartTime
}

func (t *workflowTaskImpl) Timeout() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.Task.TimeoutMinutes > 0 {
		return t.Task.TimeoutMinutes
	}
	return DefaultTaskTimeoutMins
}

func (t *workflowTaskImpl) reloadLocked() {
	if tm, e := t.eng.loadTask(t.Task.Id); e != nil {
		log.Main.Error("Failed to reload task.", log.D{"error": e.Error(), "task": t.Task.Id, "key": t.Task.Key})
	} else {
		t.Task = tm
	}
}

func (eng *Engine) NewWorkflowTask(task *model.Task) WorkflowTask {
	return &workflowTaskImpl{Task: task, eng: eng}
}

// engine is how a task runner finds the engine its task belongs to.
func (t *workflowTaskImpl) engine() *Engine { return t.eng }

// RegisterTaskRunner makes an executor available to every Engine created after
// this call. Contrib packages call it from init. To add one to a single engine,
// use Engine.RegisterTaskRunner.
func RegisterTaskRunner(exec model.TaskExecutor, runner TaskRunner) error {
	t, err := runnerType(runner)
	if err != nil {
		return err
	}
	registryMu.Lock()
	defaultRunners[exec] = t
	registryMu.Unlock()
	return nil
}

func hardFailTask(task WorkflowTask, e error) {
	task.SetStatus(model.StatusHardFailed)
	task.SetMessage(e.Error())
}

func isFinishedStatus(s model.Status) bool {
	return s == model.StatusSkipped ||
		s == model.StatusSoftFailed ||
		s == model.StatusHardFailed ||
		s == model.StatusSucceeded
}

func markTaskRunning(task WorkflowTask) {
	task.SetStatus(model.StatusRunning)
	task.SetMessage(fmt.Sprintf("Task %s running", task.Key()))
}

func skipTask(task WorkflowTask, e error) {
	task.SetStatus(model.StatusSkipped)
	task.SetMessage(e.Error())
}

func softFailTask(task WorkflowTask, e error) {
	task.SetStatus(model.StatusSoftFailed)
	task.SetMessage(e.Error())
}

func succeedTask(task WorkflowTask, m ...string) {
	task.SetStatus(model.StatusSucceeded)
	if len(m) > 0 && m[0] != "" {
		task.SetMessage(m[0])
	} else {
		task.SetMessage(fmt.Sprintf("Task %s succeeded (Yay!)", task.Key()))
	}
}

// taskCanRetry: a task left "failed, will retry" (its monitor stopped while
// it waited out a backoff) is run again; every other finished status is final
// until the workflow is resumed or reset.
func taskCanRetry(task WorkflowTask) bool {
	return task.GetStatus(true) == model.StatusSoftFailed
}

func taskIsFinished(task WorkflowTask) bool {
	s := task.GetStatus(true)
	return isFinishedStatus(s)
}

func taskIsRunning(task WorkflowTask) bool {
	return task.GetStatus(true) == model.StatusRunning
}
