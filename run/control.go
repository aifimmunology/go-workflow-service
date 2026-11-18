package run

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

// Workflows are controlled with four explicit operations. The engine never
// re-runs or stops a workflow by itself.
//
//	PauseWorkflow   stop starting tasks; tasks already running finish.
//	CancelWorkflow  stop starting tasks and interrupt the tasks that can be
//	                interrupted (pollers, Argo). Final, but see ResumeWorkflow.
//	ResumeWorkflow  re-run what did not succeed: failed, skipped and canceled
//	                tasks go back to Ready, tasks that succeeded keep their
//	                results, and the workflow goes back to Ready.
//	ResetWorkflow   start over: every task and the workflow go back to Ready.
//
// Pause and cancel take effect on a running workflow without waiting for it
// (the monitor notices before it starts the next task, and its writes cannot
// override the new status). Resume and reset take the workflow's lease while
// they work, so they cannot race a monitor that is running it; a workflow
// whose lease is held is refused with a conflict and the caller can try again
// later.
//
// A sub-workflow belongs to the Workflow task that runs it. It cannot be
// controlled on its own: the operations apply to the whole tree from the top.

// childClassPrefix starts the class of every inline sub-workflow: a class of its
// own that no monitor is configured for.
const childClassPrefix = "child-workflow-"

func isChild(w *model.Workflow) bool { return strings.HasPrefix(w.Class, childClassPrefix) }

// childWorkflowIDs lists the sub-workflows that tasks run.
func childWorkflowIDs(tasks []model.Task) []uuid.UUID {
	var ids []uuid.UUID
	for _, t := range tasks {
		if t.Executor != model.WorkflowExecutor || t.Payload == nil {
			continue
		}
		b, err := json.Marshal(t.Payload)
		if err != nil {
			continue
		}
		var p ChildWorkflowPayload
		if json.Unmarshal(b, &p) == nil && p.WorkflowId != uuid.Nil {
			ids = append(ids, p.WorkflowId)
		}
	}
	return ids
}

func errSubWorkflow(w *model.Workflow, verb string) error {
	return interlocutor.Conflict("workflow %s is a sub-workflow: it cannot be told to %s on its own, "+
		"only through the workflow that contains it", w.Id, verb)
}

// PauseWorkflow stops a Ready or Running workflow from starting more tasks.
// Tasks that are running finish. ResumeWorkflow continues it.
func (eng *Engine) PauseWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.stop(id, "pause", "paused", model.StatusPaused, model.StatusReady, model.StatusRunning)
}

// CancelWorkflow stops a Ready, Running or Paused workflow: no more tasks
// start, and tasks that can be interrupted are. It is final in that the engine
// will not run it again, but ResumeWorkflow can continue it.
func (eng *Engine) CancelWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.stop(id, "cancel", "canceled", model.StatusCanceled, model.StatusReady, model.StatusRunning, model.StatusPaused)
}

func (eng *Engine) stop(id uuid.UUID, verb, did string, to model.Status, from ...model.Status) (*model.Workflow, error) {
	w, err := eng.stores.Workflows.Get(context.Background(), id)
	if err != nil {
		return nil, err
	}
	if isChild(w) {
		return nil, errSubWorkflow(w, verb)
	}
	if !slices.Contains(from, w.Status) {
		return nil, interlocutor.Conflict("a workflow that is %s cannot be %s (only one that is %s can)",
			w.Status, did, joinStatuses(from))
	}
	updated, err := eng.setStatusIf(id, to, from)
	if err != nil {
		if interlocutor.KindOf(err) == interlocutor.KindPreconditionFailed {
			return nil, interlocutor.Conflict("workflow %s changed state while it was being %s; check it and try again", id, did)
		}
		return nil, err
	}
	eng.stopDescendants(w, to, from)
	// A canceled workflow nobody is running will never report that it ended,
	// so say so here; a running one is reported by the monitor running it.
	if to == model.StatusCanceled && (updated.ClaimedBy == "" || updated.LeaseUntil == nil || updated.LeaseUntil.Before(utcNow())) {
		eng.notifyWorkflowComplete(eng.NewRunWorkflow(updated))
	}
	return updated, nil
}

// setStatusIf changes a workflow's status only if it is currently one of from.
func (eng *Engine) setStatusIf(id uuid.UUID, to model.Status, from []model.Status) (*model.Workflow, error) {
	in := make([]any, len(from))
	for i, s := range from {
		in[i] = string(s)
	}
	return eng.stores.Workflows.Update(context.Background(), id,
		interlocutor.Patch{"status": to},
		interlocutor.Filter{"status": map[string]any{"$in": in}})
}

// stopDescendants applies the same change to the sub-workflows below w. A
// sub-workflow that has already finished (or is in another state) is left as it
// is.
func (eng *Engine) stopDescendants(w *model.Workflow, to model.Status, from []model.Status) {
	tasks, err := eng.getTasksForWorkflow(w)
	if err != nil {
		return
	}
	for _, cid := range childWorkflowIDs(tasks) {
		child, err := eng.stores.Workflows.Get(context.Background(), cid)
		if err != nil {
			continue
		}
		if _, err := eng.setStatusIf(cid, to, from); err != nil &&
			interlocutor.KindOf(err) != interlocutor.KindPreconditionFailed {
			log.Main.Warning("could not change sub-workflow status",
				log.D{"workflow": cid, "status": to, "error": err.Error()})
		}
		eng.stopDescendants(child, to, from)
	}
}

func joinStatuses(ss []model.Status) string {
	parts := make([]string, len(ss))
	for i, s := range ss {
		parts[i] = string(s)
	}
	return strings.Join(parts, " or ")
}

// ResumeWorkflow continues a Failed, Canceled or Paused workflow from where it
// stopped.
func (eng *Engine) ResumeWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.restart(id, false, restartSpec{
		action: "resume",
		did:    "resumed",
		allowed: func(s model.Status) error {
			if s == model.StatusHardFailed || s == model.StatusCanceled || s == model.StatusPaused {
				return nil
			}
			return interlocutor.Conflict("only a %s workflow can be resumed, this one is %s",
				joinStatuses([]model.Status{model.StatusHardFailed, model.StatusCanceled, model.StatusPaused}), s)
		},
		reset: func(t *model.Task) bool {
			switch t.Status {
			case model.StatusHardFailed, model.StatusSkipped, model.StatusSoftFailed, model.StatusCanceled:
				return true
			}
			return false
		},
		// the sub-workflow of every task that will run (again) must be brought
		// back too, even if the task itself never ran: it may have been
		// canceled or paused along with its parent
		child: func(t *model.Task) bool { return t.Status != model.StatusSucceeded },
	})
}

// ResetWorkflow puts a workflow and all its tasks back to Ready, so the next
// run starts from the beginning. Data the earlier run wrote is left in place.
func (eng *Engine) ResetWorkflow(id uuid.UUID) (*model.Workflow, error) {
	return eng.restart(id, false, restartSpec{
		action:  "reset",
		did:     "reset",
		allowed: func(model.Status) error { return nil },
		reset:   func(*model.Task) bool { return true },
		child:   func(*model.Task) bool { return true },
	})
}

type restartSpec struct {
	action  string                   // "resume": the verb
	did     string                   // "resumed": for messages
	allowed func(model.Status) error // on the workflow named in the request
	reset   func(*model.Task) bool   // which tasks go back to Ready
	child   func(*model.Task) bool   // whose sub-workflow is restarted too
}

// restart implements resume and reset on a workflow and, where it resets a
// Workflow task, on the sub-workflow that task runs. A sub-workflow comes back
// Paused (its initial state: its parent starts it when the task's turn comes),
// the workflow named in the request comes back Ready.
func (eng *Engine) restart(id uuid.UUID, sub bool, spec restartSpec) (*model.Workflow, error) {
	ctx := context.Background()
	w, err := eng.stores.Workflows.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !sub {
		if isChild(w) {
			return nil, errSubWorkflow(w, spec.action)
		}
		if err := spec.allowed(w.Status); err != nil {
			return nil, err
		}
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
	if !sub {
		if err := spec.allowed(w.Status); err != nil {
			return nil, err
		}
	}
	tasks, err := eng.getTasksForWorkflow(w)
	if err != nil {
		return nil, err
	}
	for i := range tasks {
		t := &tasks[i]
		if spec.child(t) {
			for _, cid := range childWorkflowIDs([]model.Task{*t}) {
				if _, err := eng.restart(cid, true, spec); err != nil {
					return nil, annotate(err, "sub-workflow of task %q", t.Key)
				}
			}
		}
		if !spec.reset(t) {
			continue
		}
		t.Status = model.StatusReady
		t.Attempt = 0
		t.StartTime, t.EndTime = time.Time{}, time.Time{}
		t.Messages = append(t.Messages, model.WorkflowMessage{
			Message: fmt.Sprintf("Task %s by request", spec.action), MonitorId: owner, Timestamp: time.Now()})
		if err := eng.SaveTask(t); err != nil {
			return nil, fmt.Errorf("could not %s task %s: %w", spec.action, t.Key, err)
		}
	}
	status := model.StatusReady
	if sub {
		status = model.StatusPaused
	}
	msgs := append(w.Messages, model.WorkflowMessage{
		Message: fmt.Sprintf("Workflow %s by request", spec.did), MonitorId: owner, Timestamp: time.Now()})
	// fenced: only written if we still hold the lease
	updated, err := eng.stores.Workflows.Update(ctx, id,
		interlocutor.Patch{"status": status, "messages": msgs},
		interlocutor.Filter{"claimedBy": owner})
	if err = fenced(err); err != nil {
		return nil, err
	}
	// let go of the lease before waking a monitor, so it can claim the workflow
	eng.release(id, owner)
	if !sub {
		eng.WakeMonitors()
	}
	return updated, nil
}
