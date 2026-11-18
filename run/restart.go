package run

import (
	"context"
	"fmt"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

// The engine never re-runs a workflow by itself. Two explicit operations do
// it on request:
//
//	ResumeWorkflow  re-run what did not succeed: tasks that failed or were
//	                skipped go back to Ready, tasks that succeeded keep their
//	                results, and the workflow goes back to Ready.
//	ResetWorkflow   start over: every task and the workflow go back to Ready.
//
// Both take the workflow's lease while they work, so they cannot race a
// monitor that is running it; a workflow whose lease is held is refused with
// a conflict and the caller can try again later.

// ResumeWorkflow re-runs a Failed or Canceled workflow from where it stopped.
func (eng *Engine) ResumeWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.restart(id, "resume", func(s model.Status) error {
		if s == model.StatusHardFailed || s == model.StatusCanceled {
			return nil
		}
		return interlocutor.Conflict("only a %s or %s workflow can be resumed, this one is %s",
			model.StatusHardFailed, model.StatusCanceled, s)
	}, func(t *model.Task) bool {
		switch t.Status {
		case model.StatusHardFailed, model.StatusSkipped, model.StatusSoftFailed, model.StatusCanceled:
			return true
		}
		return false
	})
}

// ResetWorkflow puts a workflow and all its tasks back to Ready, so the next
// run starts from the beginning. Data the earlier run wrote is left in place.
func (eng *Engine) ResetWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.restart(id, "reset", func(s model.Status) error {
		if s == model.StatusPaused {
			return interlocutor.Conflict("a %s workflow cannot be reset; set its status to %s to release it",
				model.StatusPaused, model.StatusReady)
		}
		return nil
	}, func(*model.Task) bool { return true })
}

func (eng *Engine) restart(id uuid.UUID, action string, allowed func(model.Status) error, reset func(*model.Task) bool) (*model.Workflow, error) {
	ctx := context.Background()
	w, err := eng.stores.Workflows.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := allowed(w.Status); err != nil {
		return nil, err
	}
	owner := "restart-" + uuid.NewString()[:8]
	ok, err := eng.claim(id, owner, eng.LeaseTTL)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, interlocutor.Conflict("workflow %s is being run by a monitor; try again when it has stopped", id)
	}
	defer eng.release(id, owner)

	// we hold the lease: look again at the state we are about to change
	if w, err = eng.stores.Workflows.Get(ctx, id); err != nil {
		return nil, err
	}
	if err := allowed(w.Status); err != nil {
		return nil, err
	}
	tasks, err := eng.getTasksForWorkflow(w)
	if err != nil {
		return nil, err
	}
	for i := range tasks {
		t := &tasks[i]
		if !reset(t) {
			continue
		}
		t.Status = model.StatusReady
		t.Attempt = 0
		t.StartTime, t.EndTime = time.Time{}, time.Time{}
		t.Messages = append(t.Messages, model.WorkflowMessage{
			Message: fmt.Sprintf("Task %s by request", action), MonitorId: owner, Timestamp: time.Now()})
		if err := eng.SaveTask(t); err != nil {
			return nil, fmt.Errorf("could not %s task %s: %w", action, t.Key, err)
		}
	}
	msgs := append(w.Messages, model.WorkflowMessage{
		Message: fmt.Sprintf("Workflow %s by request", action), MonitorId: owner, Timestamp: time.Now()})
	// fenced: only written if we still hold the lease
	updated, err := eng.stores.Workflows.Update(ctx, id,
		interlocutor.Patch{"status": model.StatusReady, "messages": msgs},
		interlocutor.Filter{"claimedBy": owner})
	if err = fenced(err); err != nil {
		return nil, err
	}
	// let go of the lease before waking a monitor, so it can claim the workflow
	eng.release(id, owner)
	eng.WakeMonitors()
	return updated, nil
}
