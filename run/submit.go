package run

import "github.com/aifimmunology/go-workflow-service/model"

// DryRunWorkflow checks that wf could be submitted: it creates it exactly as
// CreateWorkflow would (every task and executor payload validated, tasks
// ordered, inline child workflows created) and then deletes everything again.
// While it runs the workflow is Paused, so no monitor will touch it. wf is
// changed in the process (ids assigned, inline children replaced by
// references), so keep a copy of the definition if you need it afterwards.
func (eng *Engine) DryRunWorkflow(wf *model.Workflow) error {
	tr := &tracker{eng: eng}
	defer tr.rollback()
	wf.Status = model.StatusPaused
	return eng.saveWorkflowIn(wf, "", true, tr)
}
