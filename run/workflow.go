package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/internal/conv"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const (
	DefaultTaskTimeoutMins = 120
	workflowToolchain      = "Workflow Engine"
)

type Logger interface {
	Logs() ([]string, error)
}

type Workflow interface {
	GetId() string
	WorkflowName() string
	CreateDate() time.Time
	WorkflowTasks() ([]WorkflowTask, error)
	Finished() bool
	GetTags() map[string]string
	GetTask(string) (WorkflowTask, error)
	GetStatus() model.Status
	GetMessage() string
	GetOutput() model.DataMap
	SetStatus(model.Status)
	SetMessage(string)
	SetOutput(model.DataMap)
	SetTag(string, string)
	SetClass(string)
	AddTask(*model.Task) error
	RemoveTask(string) error
	Save()
	Reload() error
	ToJSONBytes() ([]byte, error)
}

// extend the db workflow to implement this interface
type wkflImpl struct {
	Wkfl  *model.Workflow `json:"workflow"`
	Tasks []WorkflowTask  `json:"tasks"`
	Data  *model.Data     `json:"data"`

	eng     *Engine     // where this workflow is stored
	mon     *Monitor    // the monitor running this workflow, if any
	owner   string      // set when we hold the workflow's lease: writes are fenced on it
	lost    atomic.Bool // set when we discover we no longer hold the lease
	started bool        // this run has moved the workflow to Running

	// Every task of a workflow runs in its own goroutine and they all share
	// this object, so all access to Wkfl, Tasks and Data goes through mu.
	// Exported methods lock; the *Locked helpers assume the lock is held.
	// Lock order: a workflow's mu is taken before any of its tasks' mu.
	mu sync.Mutex
}

// MarshalJSON snapshots the workflow under its lock.
func (w *wkflImpl) MarshalJSON() ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	type plain struct {
		Wkfl  *model.Workflow `json:"workflow"`
		Tasks []WorkflowTask  `json:"tasks"`
		Data  *model.Data     `json:"data"`
	}
	return json.Marshal(plain{w.Wkfl, w.Tasks, w.Data})
}

func (w *wkflImpl) monitor() *Monitor { return w.mon }

// engine is how code that holds a Workflow finds its engine.
func (w *wkflImpl) engine() *Engine { return w.eng }

// Lost reports whether another monitor has taken this workflow over.
func (w *wkflImpl) Lost() bool { return w.lost.Load() }

func (w *wkflImpl) monitorID() string {
	if w.mon == nil {
		return ""
	}
	return w.mon.ID
}

func (w *wkflImpl) AddTask(t *model.Task) error {
	if e := w.eng.SaveTask(t); e != nil {
		return e
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reloadLocked()
	w.Wkfl.TaskIds = append(w.Wkfl.TaskIds, t.Id)
	w.saveLocked()
	return nil
}

func (w *wkflImpl) CreateDate() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Wkfl.AuditInfo.Added
}

func (w *wkflImpl) Finished() bool {
	s := w.GetStatus()
	return s == model.StatusSucceeded || s == model.StatusHardFailed || s == model.StatusCanceled
}

func (w *wkflImpl) GetId() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Wkfl.Id.String()
}

func (w *wkflImpl) GetMessage() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.Wkfl.Messages) > 0 {
		return w.Wkfl.Messages[len(w.Wkfl.Messages)-1].Message
	}
	return ""
}

func (w *wkflImpl) GetOutput() model.DataMap {
	w.mu.Lock()
	defer w.mu.Unlock()
	return maps.Clone(w.outputLocked())
}

// outputLocked loads the output data if needed and returns the live map.
func (w *wkflImpl) outputLocked() model.DataMap {
	if w.Data == nil {
		if w.Wkfl.DataId == uuid.Nil {
			w.Data = &model.Data{D: model.DataMap{}}
		} else if d, e := w.eng.loadData(w.Wkfl.DataId); e != nil {
			log.Main.Error("Failed to load data for workflow.",
				log.D{"error": e.Error(), "workflow": w.Wkfl.Id.String()})
			w.Data = &model.Data{D: model.DataMap{}}
		} else {
			w.Data = d
		}
	}
	if w.Data.D == nil {
		w.Data.D = model.DataMap{}
	}
	return w.Data.D
}

func (w *wkflImpl) GetStatus() model.Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.statusLocked()
}

func (w *wkflImpl) statusLocked() model.Status {
	if w.Wkfl.Status == "" {
		w.Wkfl.Status = model.StatusReady
	}
	return w.Wkfl.Status
}

func (w *wkflImpl) GetTags() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return maps.Clone(w.Wkfl.Tags)
}

func (w *wkflImpl) GetTask(key string) (WorkflowTask, error) {
	tasks, e := w.WorkflowTasks()
	if e != nil {
		return nil, e
	}
	for _, t := range tasks {
		if t.Key() == key {
			return t, nil
		}
	}
	return nil, fmt.Errorf("task %s not found in workflow %s", key, w.WorkflowName())
}

func (w *wkflImpl) RemoveTask(key string) error {
	w.mu.Lock()
	if w.Wkfl.Id == uuid.Nil {
		defer w.mu.Unlock()
		//has not been saved yet, so just use RemoveTask on the workflow model
		return RemoveWorkflowTask(w.Wkfl, key)
	}
	w.reloadLocked()
	w.mu.Unlock()
	t, e := w.GetTask(key)
	if e != nil {
		return e
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	newIds := make([]uuid.UUID, len(w.Wkfl.TaskIds)-1)
	newTasks := make([]WorkflowTask, len(w.Tasks)-1)
	idx := 0
	//CODE IS SUPER BAD IF YOU GET THIS ERROR
	//We found a task with that key name, but its task id wasn't in the list
	superBadErr := fmt.
		Errorf("id of task with key %s, %s, was not found in the list of workflow tasks",
			key,
			t.GetId())

	for _, tid := range w.Wkfl.TaskIds {
		if tid.String() == t.GetId() {
			continue
		} else if idx >= len(newIds) {
			return superBadErr
		} else {
			newIds[idx] = tid
			idx += 1
		}
	}
	idx = 0
	for _, t := range w.Tasks {
		if t.Key() == key {
			continue
		} else if idx >= len(newTasks) {
			return superBadErr
		} else {
			newTasks[idx] = t
			idx += 1
		}
	}
	w.Wkfl.TaskIds = newIds
	w.Wkfl.Tasks = nil
	w.Tasks = newTasks
	w.saveLocked()
	return nil
}

// NB: After much hemming and hawing I decided to just log save failures here
// I could bubble up the error, but given that there is no user involved,
// All I'd be doing is just logging it in another place
// I made this decision throughout this implementation of workflows
func (w *wkflImpl) Save() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.saveLocked()
}

func (w *wkflImpl) saveLocked() {
	if id, e := w.eng.saveDataInternal(w.Wkfl.DataId, w.Data); e != nil {
		log.Main.Error("Failed to save workflow data.",
			log.D{
				"error":      e.Error(),
				"workflowId": w.Wkfl.Id.String(),
				"dataId":     w.Wkfl.DataId.String(),
			})
	} else {
		w.Wkfl.DataId = id
	}
	if e := w.eng.saveWorkflow(w.Wkfl, w.owner); e != nil {
		if errors.Is(e, ErrLeaseLost) {
			w.lost.Store(true)
		}
		log.Main.Error("Failed to save workflow.",
			log.D{"error": e.Error(), "workflow": w.Wkfl.Name})
	}
}

func (w *wkflImpl) Reload() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reloadLocked()
}

func (w *wkflImpl) reloadLocked() error {
	if w.Wkfl.Id == uuid.Nil {
		return fmt.Errorf("Cannot reload a workflow that has not been saved yet")
	}
	wkfl, e := w.eng.loadWorkflow(w.Wkfl.Id)
	if e != nil {
		return e
	}
	w.Wkfl = wkfl
	w.Tasks = nil
	w.Data = nil
	return nil
}

func (w *wkflImpl) SetClass(newClass string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	log.Main.Info("Setting new class for workflow",
		log.D{"workflow": w.Wkfl.Id.String(), "oldClass": w.Wkfl.Class, "newClass": newClass})
	w.reloadLocked()
	w.Wkfl.Class = newClass
	w.saveLocked()
}

func (w *wkflImpl) SetMessage(m string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	log.Main.Info("Setting workflow message",
		log.D{
			"workflow": w.Wkfl.Id.String(),
			"monitor":  w.monitorID(),
			"message":  m,
			"status":   w.statusLocked()})
	w.reloadLocked()
	w.Wkfl.Messages = append(w.Wkfl.Messages,
		model.WorkflowMessage{
			Message:   fmt.Sprintf("%s via monitor %s", m, w.monitorID()),
			Timestamp: time.Now()})
	w.saveLocked()
}

func (w *wkflImpl) SetOutput(d model.DataMap) {
	w.mu.Lock()
	defer w.mu.Unlock()
	//make sure we load or set the current output data before adding new
	w.outputLocked()
	w.Data.Merge(d)
	w.saveLocked()
}

// SetStatus changes the workflow's status. While a monitor is running the
// workflow (it holds the lease) the change is a single conditional update: it
// is made only if the workflow is still ours and has not been stopped by
// request (Paused or Canceled), so pausing or canceling a running workflow
// can never be overwritten by the monitor, and the monitor never overwrites it
// by saving a stale copy. (A sub-workflow, which starts Paused, may move from
// Paused to Running once, when its parent starts it.) If the change is refused
// the workflow keeps the status it was given.
func (w *wkflImpl) SetStatus(s model.Status) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reloadLocked()
	if w.owner == "" {
		// not run under a lease: a plain save
		w.Wkfl.Status = s
		w.saveLocked()
		return
	}
	from := []any{string(model.StatusReady), string(model.StatusRunning)}
	if s == model.StatusRunning && !w.started && isChild(w.Wkfl) {
		from = append(from, string(model.StatusPaused))
	}
	_, err := w.eng.stores.Workflows.Update(context.Background(), w.Wkfl.Id,
		interlocutor.Patch{"status": s},
		interlocutor.Filter{"claimedBy": w.owner, "status": map[string]any{"$in": from}})
	switch {
	case err == nil:
		if s == model.StatusRunning {
			w.started = true
		}
	case interlocutor.KindOf(err) == interlocutor.KindPreconditionFailed:
		// either someone else holds the workflow now, or it was paused or
		// canceled: find out which
		if cur, e := w.eng.loadWorkflow(w.Wkfl.Id); e == nil && cur.ClaimedBy != w.owner {
			w.lost.Store(true)
		} else {
			log.Main.Info("Workflow was stopped by request; its status was not changed",
				log.D{"workflow": w.Wkfl.Name, "wanted": s})
		}
	default:
		log.Main.Error("Failed to save workflow status.",
			log.D{"error": err.Error(), "workflow": w.Wkfl.Name})
	}
	w.reloadLocked()
}

func (w *wkflImpl) SetTag(key, val string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reloadLocked()
	if w.Wkfl.Tags == nil {
		w.Wkfl.Tags = map[string]string{}
	}
	w.Wkfl.Tags[key] = val
	w.saveLocked()
}

func (w *wkflImpl) ToJSONBytes() ([]byte, error) {
	container := map[string]any{}
	w.mu.Lock()
	e := conv.AnyToTarget(w.Wkfl, &container)
	w.mu.Unlock()
	if e != nil {
		return nil, fmt.Errorf("can't marshal workflow in map. %s", e.Error())
	}
	delete(container, "taskIds")
	delete(container, "claimedBy")
	delete(container, "leaseUntil")
	container["data"] = w.GetOutput()
	tasks, e := w.WorkflowTasks()
	if e != nil {
		return nil, e
	}
	tasksContainer := make([]map[string]any, len(tasks))
	for i, t := range tasks {
		tasksContainer[i] = map[string]any{
			"id":        t.GetId(),
			"key":       t.Key(),
			"status":    t.GetStatus(),
			"dependsOn": t.DependsOn(),
			"alwaysRun": t.AlwaysRun(),
			"data":      t.GetOutput(),
			"tags":      t.GetTags(),
			"messages":  t.GetMessages()}
	}
	container["tasks"] = tasksContainer
	return json.Marshal(container)
}

func (w *wkflImpl) WorkflowName() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Wkfl.Name
}

func (w *wkflImpl) WorkflowTasks() ([]WorkflowTask, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.Tasks == nil {
		tasks, e := w.eng.getTasksForWorkflow(w.Wkfl)
		if e != nil {
			return nil, e
		} else if oe := orderTasks(tasks); oe != nil {
			return nil, oe
		}
		r := []WorkflowTask{}
		/*
			BEWARE THE GOLANG ITERATE BY VALUE. It bit me right here.
			Old code looked like this:

			for _, task := range tasks {
			  r = append(r, w.eng.NewWorkflowTask(&task))
			}

			But that passed a pointer to the value of task, which changed with iteration
			So I ended up with a bunch of workflow tasks that all pointed
			to this last task in the list.
			This bites me. Every. Single. Time.
		*/
		for idx := range tasks {
			t := w.eng.NewWorkflowTask(&tasks[idx]).(*workflowTaskImpl)
			t.monitorID = w.monitorID()
			r = append(r, t)
		}
		w.Tasks = r
	}
	return slices.Clone(w.Tasks), nil
}

func (eng *Engine) NewRunWorkflow(w *model.Workflow) *wkflImpl {
	return &wkflImpl{Wkfl: w, eng: eng}
}

func (m *Monitor) newWorkflow(w *model.Workflow) *wkflImpl {
	return &wkflImpl{Wkfl: w, mon: m, eng: m.eng}
}

func hardFailWorkflow(wkfl Workflow, e error) {
	wkfl.SetMessage(e.Error())
	wkfl.SetStatus(model.StatusHardFailed)
}

func startWorkflow(wkfl Workflow) {
	wkfl.SetMessage(fmt.Sprintf("Workflow %s is running", wkfl.WorkflowName()))
	wkfl.SetStatus(model.StatusRunning)
}

func succeedWorkflow(wkfl Workflow, m ...string) {
	if len(m) > 0 && m[0] != "" {
		wkfl.SetMessage(m[0])
	} else {
		wkfl.SetMessage("Workflow succeeded. Yay!")
	}
	wkfl.SetStatus(model.StatusSucceeded)
}
