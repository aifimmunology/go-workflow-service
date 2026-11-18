package run

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const (
	WorkflowHeaderFlag     = "X-Workflow-Id"
	TaskHeaderFlag         = "X-Workflow-Task-Id"
	defaultWorkflowRuntime = 30 * time.Minute
)

type TaskRunner interface {
	Name() string
	ExpectedRuntime() time.Duration
	SetTask(WorkflowTask)
	Run(Workflow) error
	Monitor(Workflow) error
	CanRetry() bool
}

// ChildWorkflowPayload is the payload of a "Workflow" task: a workflow that is
// run as one step of its parent.
//
//	payload:
//	  workflowId: <uuid>     # an existing workflow, or
//	  workflow: { name: ..., tasks: [...] }   # defined inline, same shape as a
//	                                          # top-level workflow
//
// An inline definition is created together with the parent: a Paused workflow
// of its own, in a class no monitor serves, that the parent runs when the task's
// turn comes. The inline body is then replaced by the new workflowId. Creating
// the parent fails, and creates nothing, if the child cannot be created.
type ChildWorkflowPayload struct {
	WorkflowId uuid.UUID       `json:"workflowId,omitempty" bson:"workflowId" yaml:"workflowId,omitempty"`
	Workflow   *model.Workflow `json:"workflow,omitempty" bson:"workflow,omitempty" yaml:"workflow,omitempty"`
}

// maxChildDepth bounds how deeply inline workflows may nest.
const maxChildDepth = 8

// createInlineChild turns the inline sub-workflow definition in a Workflow
// task's payload into a created child workflow, and rewrites the payload to
// reference it. The definition is the only way to name a sub-workflow: a task
// cannot point at a workflow that already exists, because that workflow would
// then be run, paused, canceled, reset and resumed by whoever wrote the task.
// Other tasks are left alone. What it creates is recorded in tr.
func (eng *Engine) createInlineChild(t *model.Task, tr *tracker) error {
	if t.Executor != model.WorkflowExecutor {
		return nil
	}
	var m map[string]any
	if t.Payload != nil {
		// a payload arrives as a map from JSON or YAML, or as a struct from Go
		b, err := json.Marshal(t.Payload)
		if err == nil {
			err = json.Unmarshal(b, &m)
		}
		if err != nil {
			return interlocutor.BadRequest("the payload of a Workflow task must be an object")
		}
	}
	raw, inline := m["workflow"]
	if !inline || raw == nil {
		return interlocutor.BadRequest("a Workflow task must define its sub-workflow inline, under payload.workflow")
	}
	if id, has := m["workflowId"]; has && id != nil && id != "" && id != uuid.Nil.String() {
		return interlocutor.BadRequest("a Workflow task defines its sub-workflow inline; it cannot refer to one by workflowId")
	}
	if tr.depth >= maxChildDepth {
		return interlocutor.BadRequest("inline workflows are nested more than %d deep", maxChildDepth)
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return interlocutor.BadRequest("the inline workflow is not valid: %s", err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields() // a misspelt field is an error, not silently ignored
	var child model.Workflow
	if err := dec.Decode(&child); err != nil {
		return interlocutor.BadRequest("the inline workflow is not valid: %s", err)
	}
	if len(child.Tasks) == 0 {
		return interlocutor.BadRequest("the inline workflow has no tasks")
	}
	// a workflow of its own that nothing but its parent will run
	child.Id = uuid.Nil
	child.Class = childClassPrefix + uuid.NewString()
	child.Status = model.StatusPaused
	tr.depth++
	defer func() { tr.depth-- }()
	if err := eng.saveWorkflowIn(&child, "", true, tr); err != nil {
		name := child.Name
		if name == "" {
			name = "(unnamed)"
		}
		return annotate(err, "inline workflow %s", name)
	}
	t.Payload = map[string]any{"workflowId": child.Id.String()}
	return nil
}

func (swp *ChildWorkflowPayload) Validate() error {
	if swp.WorkflowId == uuid.Nil {
		return fmt.Errorf("Workflow Id was not set")
	}
	return nil
}

type workflowEngineTaskRunner struct{ task WorkflowTask }

// CanRetry is false: a child workflow that has failed is finished and cannot be
// run again by repeating the task. Resume or reset the parent instead.
func (workflowEngineTaskRunner) CanRetry() bool {
	return false
}

func (w *workflowEngineTaskRunner) ExpectedRuntime() time.Duration {
	payload := ChildWorkflowPayload{}
	eng := engineOf(w.task)
	if w.task == nil || eng == nil {
		log.Main.Error("Task was not set, cannot get expected runtime", log.D{"task": "nil"})
		return defaultWorkflowRuntime
	} else if ce := w.task.LoadConfig(&payload); ce != nil {
		log.Main.Error(
			"Cannot load child workflow payload to get expected runtime",
			log.D{"error": ce.Error(), "task": w.task.Key()},
		)
		return defaultWorkflowRuntime
	} else {
		return eng.CalculateExpectedWorkflowRuntime(payload.WorkflowId)
	}
}

func (w *workflowEngineTaskRunner) Monitor(workflow Workflow) error {
	//it's the same as run
	return w.Run(workflow)
}

func (workflowEngineTaskRunner) Name() string {
	return "Workflow Engine"
}

func (w *workflowEngineTaskRunner) Run(workflow Workflow) error {
	if w.task == nil {
		return fmt.Errorf("task was not set for %s, cannot run child workflow", w.Name())
	}
	mon := monitorOf(workflow)
	if mon == nil {
		return fmt.Errorf("no monitor available to run child workflow of task %s", w.task.Key())
	}
	eng := mon.eng
	payload := ChildWorkflowPayload{}
	if ce := w.task.LoadConfig(&payload); ce != nil {
		return ce
	} else if ve := payload.Validate(); ve != nil {
		return ve
	} else if wkfl, we := eng.GetWorkflow(payload.WorkflowId); we != nil {
		return we
	} else {
		log.Main.Info(
			"Initiating run of child workflow",
			log.D{"task": w.task.Key(), "parent workflow": workflow.GetId(), "child workflow": payload.WorkflowId},
		)
		// run the child inline on the parent's monitor, under its own lease
		impl, ok := wkfl.(*wkflImpl)
		if mon == nil || !ok {
			return fmt.Errorf("no monitor available to run child workflow %s", payload.WorkflowId)
		}
		if got, ce := eng.claim(impl.Wkfl.Id, mon.ID, mon.LeaseTTL); ce != nil {
			return ce
		} else if !got {
			return fmt.Errorf("child workflow %s is being run by another monitor", payload.WorkflowId)
		}
		impl.mon, impl.owner = mon, mon.ID
		mon.runWorkflow(impl)
		wkfl, we = eng.GetWorkflow(payload.WorkflowId)
		if we != nil {
			return fmt.Errorf("unable to reload child workflow after run completed. %s", we.Error())
		} else {
			log.Main.Info(
				"Child workflow completed",
				log.D{
					"task":            w.task.Key(),
					"status":          wkfl.GetStatus(),
					"parent workflow": workflow.GetId(),
					"child workflow":  payload.WorkflowId,
				},
			)
			if wkfl.GetStatus() != model.StatusSucceeded {
				return fmt.Errorf("child workflow %s ended in status %s", wkfl.WorkflowName(), wkfl.GetStatus())
			}
			return nil
		}
	}
}

func (w *workflowEngineTaskRunner) SetTask(t WorkflowTask) {
	w.task = t
}

// workflowEngine finds the engine a workflow belongs to.
func workflowEngine(w Workflow) *Engine {
	if e, ok := w.(interface{ engine() *Engine }); ok {
		return e.engine()
	}
	return nil
}

// engineOf finds the engine a task belongs to.
func engineOf(t WorkflowTask) *Engine {
	if e, ok := t.(interface{ engine() *Engine }); ok {
		return e.engine()
	}
	return nil
}

func monitorOf(w Workflow) *Monitor {
	if mo, ok := w.(interface{ monitor() *Monitor }); ok {
		return mo.monitor()
	}
	return nil
}
