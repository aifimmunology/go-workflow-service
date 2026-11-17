package run

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const WorkflowTaskDataClass string = "TaskOutputData"

// taskRunnerMap holds the registered runners. Core registers HTTP, HTTPPoller
// and Workflow; add others (e.g. from contrib/) with RegisterTaskRunner.
var taskRunnerMap = map[model.TaskExecutor]reflect.Type{
	model.HTTPExecutor:       reflect.TypeFor[*httpTaskRunner](),
	model.HTTPPollerExecutor: reflect.TypeFor[*httpPollerTaskRunner](),
	model.WorkflowExecutor:   reflect.TypeFor[*workflowEngineTaskRunner](),
}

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

	monitorID string // for messages: which monitor ran this
}

func (t *workflowTaskImpl) AlwaysRun() bool {
	return t.Task.AlwaysRun
}

func (t *workflowTaskImpl) CanFail() bool {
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
	return t.Task.DependsOn
}

func (t *workflowTaskImpl) EndTime() time.Time {
	return t.Task.EndTime
}

func (t *workflowTaskImpl) ExpectedDuration() time.Duration {
	return time.Duration(t.Task.ExpectedRunMinutes) * time.Minute
}

func (t *workflowTaskImpl) GetId() string {
	return t.Task.Id.String()
}

func (t *workflowTaskImpl) GetMessage() string {
	if len(t.Task.Messages) > 0 {
		return t.Task.Messages[len(t.Task.Messages)-1].Message
	}
	return "I have nothing to tell you"
}

func (t *workflowTaskImpl) GetMessages() []model.WorkflowMessage {
	return t.Task.Messages
}

func (t *workflowTaskImpl) GetOutput() model.DataMap {
	if t.Data == nil {
		if t.Task.OutputDataId == uuid.Nil {
			t.Data = &model.Data{Class: WorkflowTaskDataClass, D: model.DataMap{}}
		} else if d, e := loadData(t.Task.OutputDataId); e != nil {
			log.Main.Error("Failed to load data for task.", log.D{"error": e.Error(), "task": t.Task.Id.String()})
			t.Data = &model.Data{Class: WorkflowTaskDataClass, D: model.DataMap{}}
		} else {
			t.Data = d
		}
	}
	return t.Data.D
}

func (t *workflowTaskImpl) GetStatus(reload ...bool) model.Status {
	if len(reload) > 0 && reload[0] {
		t.reload()
	}
	return t.Task.Status
}

func (t *workflowTaskImpl) GetTags() map[string]string {
	if t.Task.Tags == nil {
		return map[string]string{}
	}
	return t.Task.Tags
}

func (t *workflowTaskImpl) IsChildWorkflow() bool {
	if _, e := t.ChildWorkflowId(); e == nil {
		return true
	}
	return false
}

func (t *workflowTaskImpl) Key() string {
	return t.Task.Key
}

// load task should take the task payload and load into the delivered object
// e.g. argo workflow, cloudrun service spec
func (t *workflowTaskImpl) LoadConfig(target any) error {
	if b, e := json.Marshal(t.Task.Payload); e != nil {
		return fmt.Errorf("could not mashal payload %v into bytes. %s", t.Task.Payload, e.Error())
	} else if je := json.Unmarshal(b, target); je != nil {
		return fmt.Errorf("could not marshal %s into target of type %T. %s", string(b), target, je.Error())
	}
	return nil
}

func (t *workflowTaskImpl) Payload() any {
	return t.Task.Payload
}

func (t *workflowTaskImpl) Runner() (TaskRunner, error) {
	if t.Task.Executor == "" {
		return nil, fmt.Errorf("task executor for %s was not set", t.Key())
	}
	if runner, e := getTaskRunner(t.Task); e != nil {
		return nil, e
	} else {
		runner.SetTask(t)
		return runner, nil
	}
}

func (t *workflowTaskImpl) Save() {
	if id, e := saveDataInternal(t.Task.OutputDataId, t.Data); e != nil {
		log.Main.Error("Failed to save task data",
			log.D{"error": e.Error(), "task": t.Task.Id.String(), "key": t.Task.Key})
	} else {
		t.Task.OutputDataId = id
	}
	if e := SaveTask(t.Task); e != nil {
		log.Main.Error("Failed to save task", log.D{"error": e.Error(), "task": t.Task.Id, "key": t.Task.Key})
	}
}

func (t *workflowTaskImpl) SetMessage(msg string) {
	t.reload()
	t.Task.Messages = append(
		t.Task.Messages,
		model.WorkflowMessage{Message: fmt.Sprintf("%s via monitor %s", msg, t.monitorID), Timestamp: time.Now()},
	)
	t.Save()
}

func (t *workflowTaskImpl) SetOutput(d model.DataMap) {
	t.reload()
	if t.Data == nil {
		t.GetOutput()
	}
	t.Data.Merge(d)
	t.Save()
}

func (t *workflowTaskImpl) SetPayload(p any) {
	t.Task.SetPayload(p)
	t.Save()
}

func (t *workflowTaskImpl) SetStatus(status model.Status) {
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
	t.Save()
}

func (t *workflowTaskImpl) SetTag(k, v string) {
	if t.Task.Tags == nil {
		t.Task.Tags = map[string]string{}
	}
	t.Task.Tags[k] = v
	t.Save()
}

func (t *workflowTaskImpl) StartTime() time.Time {
	return t.Task.StartTime
}

func (t *workflowTaskImpl) Timeout() int {
	if t.Task.TimeoutMinutes > 0 {
		return t.Task.TimeoutMinutes
	}
	return DefaultTaskTimeoutMins
}

func (t *workflowTaskImpl) reload() {
	if tm, e := loadTask(t.Task.Id); e != nil {
		log.Main.Error("Failed to reload task.", log.D{"error": e.Error(), "task": t.Task.Id, "key": t.Task.Key})
	} else {
		t.Task = tm
	}
}

func NewWorkflowTask(task *model.Task) WorkflowTask {
	return &workflowTaskImpl{Task: task}
}

func RegisterTaskRunner(exec model.TaskExecutor, runner TaskRunner) error {
	if reflect.TypeOf(runner).Kind() != reflect.Ptr {
		return fmt.Errorf("task runner %T must be a pointer type", runner)
	}
	taskRunnerMap[exec] = reflect.TypeOf(runner)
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

func taskCanRetry(task WorkflowTask) bool {
	s := task.GetStatus(true)
	return s == model.StatusSkipped || s == model.StatusSoftFailed
}

func taskIsFinished(task WorkflowTask) bool {
	s := task.GetStatus(true)
	return isFinishedStatus(s)
}

func taskIsRunning(task WorkflowTask) bool {
	return task.GetStatus(true) == model.StatusRunning
}
