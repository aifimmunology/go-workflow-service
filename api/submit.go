package api

import (
	"context"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
)

// A workflow is submitted whole: POST /workflow with its tasks (and data)
// inline. A task may carry data too. The wrappers below route creation
// through the run engine, which creates the pieces first, in order, links
// them, and undoes everything if any step fails (see Engine.CreateWorkflow).
// Updates can't carry tasks or data: use the task and data endpoints.

type workflowStore struct {
	interlocutor.Store[model.Workflow]
	eng *run.Engine
}

func (s workflowStore) Create(ctx context.Context, w *model.Workflow) (*model.Workflow, error) {
	if err := s.eng.CreateWorkflow(w); err != nil {
		return nil, err
	}
	s.eng.WakeMonitors() // don't wait out the monitor's idle backoff
	return s.Store.Get(ctx, w.Id)
}

func (s workflowStore) Update(ctx context.Context, id any, p interlocutor.Patch, cond interlocutor.Filter) (*model.Workflow, error) {
	if err := inlineOnCreate(p, "tasks", "data"); err != nil {
		return nil, err
	}
	w, err := s.Store.Update(ctx, id, p, cond)
	if err == nil {
		s.eng.WakeMonitors() // e.g. a status set back to a runnable one
	}
	return w, err
}

type taskStore struct {
	interlocutor.Store[model.Task]
	eng *run.Engine
}

func (s taskStore) Create(ctx context.Context, t *model.Task) (*model.Task, error) {
	if err := s.eng.CreateTask(t); err != nil {
		return nil, err
	}
	return s.Store.Get(ctx, t.Id)
}

func (s taskStore) Update(ctx context.Context, id any, p interlocutor.Patch, cond interlocutor.Filter) (*model.Task, error) {
	if err := inlineOnCreate(p, "data"); err != nil {
		return nil, err
	}
	return s.Store.Update(ctx, id, p, cond)
}

func inlineOnCreate(p interlocutor.Patch, fields ...string) error {
	for _, f := range fields {
		if _, has := p[f]; has {
			return interlocutor.BadRequest("%q can only be supplied when creating; use the data and task endpoints to change it later", f)
		}
	}
	return nil
}
