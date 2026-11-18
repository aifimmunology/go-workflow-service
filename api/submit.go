package api

import (
	"context"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
)

// A workflow is submitted whole: POST /workflow with its tasks (and data)
// inline. A task may carry data too. The wrapper below routes creation through
// the run engine, which creates the pieces first, in order, links them, and
// undoes everything if any step fails (see Engine.CreateWorkflow).
//
// Workflows can be created and read, and nothing else: they are changed only
// by the engine and by the control endpoints (pause, cancel, resume, reset).
// Tasks and data are read-only, created only as part of a workflow.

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
