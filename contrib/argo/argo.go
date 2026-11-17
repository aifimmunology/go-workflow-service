// Package argo adds an "Argo" task executor that runs each task as an Argo
// Workflows workflow on a Kubernetes cluster.
//
// Import it for its side effect, or call Register:
//
//	import _ "github.com/aifimmunology/go-workflow-service/contrib/argo"
//
// Task payload:
//
//	executor: Argo
//	payload:
//	  workflow: { ...an Argo Workflow object... }   # or
//	  file: path/to/workflow.yaml                    # relative to the service's working directory
//	  parameters: {name: value}                      # becomes spec.arguments.parameters
//	  serviceAccount: my-sa                          # optional
//
// Configuration: WORKFLOW_ARGO_NAMESPACE (default "default"); the cluster comes
// from the in-cluster config or ~/.kube/config (KUBECONFIG honoured).
// Argo workflows are deleted when the task ends unless WORKFLOW_DEBUG=true.
package argo

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"

	"github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned"
	typed "github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned/typed/workflow/v1alpha1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	// Executor is the task executor name this package registers.
	Executor model.TaskExecutor = "Argo"
	// WorkflowTag is the task tag that records the Argo workflow's name, so
	// a restarted service resumes monitoring instead of launching a second one.
	WorkflowTag = "argoWorkflowName"

	defaultRuntime = 10 * time.Minute
)

// PollInterval is how often a running Argo workflow is checked.
var PollInterval = 5 * time.Second

func init() { Register() }

// Register adds the Argo executor to the engine.
func Register() { run.RegisterTaskRunner(Executor, &taskRunner{}) }

// Payload is the Argo task payload.
type Payload struct {
	Workflow       map[string]any    `json:"workflow,omitempty" yaml:"workflow,omitempty"`
	File           string            `json:"file,omitempty" yaml:"file,omitempty"`
	Parameters     map[string]string `json:"parameters,omitempty" yaml:"parameters,omitempty"`
	ServiceAccount string            `json:"serviceAccount,omitempty" yaml:"serviceAccount,omitempty"`
}

func (p *Payload) build() (*v1alpha1.Workflow, error) {
	var wf v1alpha1.Workflow
	switch {
	case p.Workflow != nil:
		if err := convert(p.Workflow, &wf); err != nil {
			return nil, fmt.Errorf("invalid argo workflow in payload: %w", err)
		}
	case p.File != "":
		b, err := os.ReadFile(p.File)
		if err != nil {
			return nil, err
		}
		if err := yaml.Unmarshal(b, &wf); err != nil {
			return nil, fmt.Errorf("invalid argo workflow file %s: %w", p.File, err)
		}
	default:
		return nil, fmt.Errorf("argo payload needs either workflow or file")
	}
	if len(p.Parameters) > 0 {
		names := make([]string, 0, len(p.Parameters))
		for k := range p.Parameters {
			names = append(names, k)
		}
		sort.Strings(names)
		wf.Spec.Arguments.Parameters = nil
		for _, k := range names {
			wf.Spec.Arguments.Parameters = append(wf.Spec.Arguments.Parameters,
				v1alpha1.Parameter{Name: k, Value: v1alpha1.AnyStringPtr(p.Parameters[k])})
		}
	}
	if p.ServiceAccount != "" {
		wf.Spec.ServiceAccountName = p.ServiceAccount
	}
	return &wf, nil
}

type taskRunner struct{ task run.WorkflowTask }

func (*taskRunner) Name() string                    { return string(Executor) }
func (*taskRunner) ExpectedRuntime() time.Duration  { return defaultRuntime }
func (*taskRunner) CanRetry() bool                  { return true }
func (t *taskRunner) SetTask(task run.WorkflowTask) { t.task = task }
func (t *taskRunner) Monitor(w run.Workflow) error  { return t.run(w, true) }
func (t *taskRunner) Run(w run.Workflow) error      { return t.run(w, false) }

func (t *taskRunner) run(_ run.Workflow, resume bool) error {
	if t.task == nil {
		return fmt.Errorf("task was not set, cannot run argo workflow")
	}
	client, err := newClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(t.task.Timeout())*time.Minute)
	defer cancel()

	name, has := t.task.GetTags()[WorkflowTag]
	if !has || !resume {
		var p Payload
		if err := t.task.LoadConfig(&p); err != nil {
			return err
		}
		wf, err := p.build()
		if err != nil {
			return err
		}
		created, err := client.Create(ctx, wf, meta.CreateOptions{})
		if err != nil {
			return fmt.Errorf("could not create argo workflow: %w", err)
		}
		name = created.Name
		t.task.SetTag(WorkflowTag, name)
	}
	defer cleanup(client, name)

	for {
		wf, err := client.Get(ctx, name, meta.GetOptions{})
		if err == nil && !wf.Status.FinishedAt.IsZero() {
			if wf.Status.Phase == v1alpha1.WorkflowSucceeded {
				t.task.SetOutput(outputs(wf))
				return nil
			}
			return fmt.Errorf("argo workflow %s ended in phase %s: %s", name, wf.Status.Phase, wf.Status.Message)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("argo workflow %s timed out after %d minutes", name, t.task.Timeout())
		case <-time.After(PollInterval):
		}
	}
}

// Logs reports the Argo workflow's phase and per-step messages. Pod logs are
// left to your cluster's log tooling.
func (t *taskRunner) Logs() ([]string, error) {
	if t.task == nil {
		return nil, fmt.Errorf("task was not set, cannot fetch logs")
	}
	name, has := t.task.GetTags()[WorkflowTag]
	if !has {
		return nil, fmt.Errorf("task %s has no argo workflow yet", t.task.Key())
	}
	client, err := newClient()
	if err != nil {
		return nil, err
	}
	wf, err := client.Get(context.Background(), name, meta.GetOptions{})
	if err != nil {
		return nil, err
	}
	logs := []string{fmt.Sprintf("argo workflow %s: %s %s", name, wf.Status.Phase, wf.Status.Message)}
	for _, n := range wf.Status.Nodes {
		if n.Message != "" {
			logs = append(logs, fmt.Sprintf("%s (%s): %s", n.DisplayName, n.Phase, n.Message))
		}
	}
	return logs, nil
}

func outputs(wf *v1alpha1.Workflow) model.DataMap {
	out := model.DataMap{}
	for _, node := range wf.Status.Nodes {
		if node.Outputs == nil {
			continue
		}
		for _, p := range node.Outputs.Parameters {
			out[p.Name] = p.GetValue()
		}
	}
	return out
}

func cleanup(client typed.WorkflowInterface, name string) {
	if strings.EqualFold(os.Getenv("WORKFLOW_DEBUG"), "true") {
		return
	}
	client.Delete(context.Background(), name, meta.DeleteOptions{})
}

func newClient() (typed.WorkflowInterface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}).ClientConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("can't initialize Kubernetes config: %w", err)
	}
	cs, err := versioned.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	ns := os.Getenv("WORKFLOW_ARGO_NAMESPACE")
	if ns == "" {
		ns = "default"
	}
	return cs.ArgoprojV1alpha1().Workflows(ns), nil
}
