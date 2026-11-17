package model

// TaskExecutor names the runner that executes a task. Core ships HTTP,
// HTTPPoller and Workflow; others (e.g. contrib/argo) register more with
// run.RegisterTaskRunner.
type TaskExecutor string

const (
	HTTPExecutor       TaskExecutor = "HTTP"
	HTTPPollerExecutor TaskExecutor = "HTTPPoller"
	WorkflowExecutor   TaskExecutor = "Workflow"
)

func (te TaskExecutor) String() string { return string(te) }
