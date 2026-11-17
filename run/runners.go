package run

import (
	"fmt"
	"time"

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

type ChildWorkflowPayload struct {
	WorkflowId uuid.UUID `json:"workflowId" bson:"workflowId" yaml:"workflowId"`
	Workflow   *model.Workflow
}

func (swp *ChildWorkflowPayload) Save() error {
	if swp.WorkflowId != uuid.Nil {
		//already been saved
		return nil
	} else if swp.Workflow == nil {
		return fmt.Errorf("no workflow was set. Cannot save")
	} else {
		//create a unique guid as a class for this workflow
		//and then put it in "paused"
		//so that nobody monitors or runs it except us
		log.Main.Info("Saving child workflow payload", log.D{"name": swp.Workflow.Name})
		swp.Workflow.Class = fmt.Sprintf("child-workflow-%s", uuid.New())
		swp.Workflow.Status = model.StatusPaused
		if e := SubmitWorkflow(swp.Workflow); e != nil {
			return e
		} else {
			log.Main.Info(
				"Child workflow payload saved",
				log.D{"name": swp.Workflow.Name, "id": swp.Workflow.Id.String()},
			)
			swp.WorkflowId = swp.Workflow.Id
		}
	}
	return nil
}

func (swp *ChildWorkflowPayload) Validate() error {
	if swp.WorkflowId == uuid.Nil {
		return fmt.Errorf("Workflow Id was not set")
	}
	return nil
}

type workflowEngineTaskRunner struct{ task WorkflowTask }

func (workflowEngineTaskRunner) CanRetry() bool {
	return true
}

func (w *workflowEngineTaskRunner) ExpectedRuntime() time.Duration {
	payload := ChildWorkflowPayload{}
	if w.task == nil {
		log.Main.Error("Task was not set, cannot get expected runtime", log.D{"task": "nil"})
		return defaultWorkflowRuntime
	} else if ce := w.task.LoadConfig(&payload); ce != nil {
		log.Main.Error(
			"Cannot load child workflow payload to get expected runtime",
			log.D{"error": ce.Error(), "task": w.task.Key()},
		)
		return defaultWorkflowRuntime
	} else {
		return CalculateExpectedWorkflowRuntime(payload.WorkflowId)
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
	payload := ChildWorkflowPayload{}
	if ce := w.task.LoadConfig(&payload); ce != nil {
		return ce
	} else if ve := payload.Validate(); ve != nil {
		return ve
	} else if wkfl, we := GetWorkflow(payload.WorkflowId); we != nil {
		return we
	} else {
		log.Main.Info(
			"Initiating run of child workflow",
			log.D{"task": w.task.Key(), "parent workflow": workflow.GetId(), "child workflow": workflow.GetId()},
		)
		// run the child inline on the parent's monitor, under its own lease
		mon := monitorOf(workflow)
		impl, ok := wkfl.(*wkflImpl)
		if mon == nil || !ok {
			return fmt.Errorf("no monitor available to run child workflow %s", payload.WorkflowId)
		}
		if got, ce := claim(impl.Wkfl.Id, mon.ID, mon.LeaseTTL); ce != nil {
			return ce
		} else if !got {
			return fmt.Errorf("child workflow %s is being run by another monitor", payload.WorkflowId)
		}
		impl.mon, impl.owner = mon, mon.ID
		mon.runWorkflow(impl)
		wkfl, we = GetWorkflow(payload.WorkflowId)
		if we != nil {
			return fmt.Errorf("unable to reload child workflow after run completed. %s", we.Error())
		} else {
			log.Main.Info(
				"Child workflow completed",
				log.D{
					"task":            w.task.Key(),
					"status":          wkfl.GetStatus(),
					"parent workflow": workflow.GetId(),
					"child workflow":  workflow.GetId(),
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

func monitorOf(w Workflow) *Monitor {
	if mo, ok := w.(interface{ monitor() *Monitor }); ok {
		return mo.monitor()
	}
	return nil
}
