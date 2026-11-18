// Package argo adds an "Argo" task executor that runs each task as an Argo
// Workflows workflow on the Kubernetes cluster the service runs in.
//
// The executor is DISABLED by default. Nothing is registered and no task can
// run unless the operator sets WORKFLOW_ARGO_ENABLED=true. This is deliberate:
// anyone who can submit a task can start workflows with the service's cluster
// credentials, so enable it only when the API is protected by real
// authentication and authorization.
//
// Tasks can only launch a WorkflowTemplate that already exists in the cluster;
// they cannot supply a workflow manifest, a namespace or a service account.
//
//	executor: Argo
//	payload:
//	  templateName: align-reads        # name of an installed WorkflowTemplate
//	  parameters: {name: value}        # becomes spec.arguments.parameters
//
// Configuration (operator only, never taken from a task):
//
//	WORKFLOW_ARGO_ENABLED          must be "true" to use the executor
//	WORKFLOW_ARGO_NAMESPACE        namespace for workflows; defaults to the namespace the
//	                               service's pod runs in, or "default" outside a cluster
//	WORKFLOW_ARGO_SERVICE_ACCOUNT  service account the workflows run as; if unset, the
//	                               namespace's default Argo service account applies
//
// The cluster comes from the in-cluster config or ~/.kube/config (KUBECONFIG
// honoured). Argo workflows are deleted when the task ends unless
// WORKFLOW_DEBUG=true.
package argo

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"

	"github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned"
	typed "github.com/argoproj/argo-workflows/v3/pkg/client/clientset/versioned/typed/workflow/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// PollInterval is how often a running Argo workflow is checked.
var PollInterval = 5 * time.Second

// templateName is a Kubernetes DNS-1123 subdomain.
var templateName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$`)

// Enabled reports whether the operator has turned the Argo executor on.
func Enabled() bool { return strings.EqualFold(os.Getenv("WORKFLOW_ARGO_ENABLED"), "true") }

// The executor registers itself only when enabled, so a disabled service
// rejects Argo tasks at creation time as having an unknown executor.
func init() {
	if Enabled() {
		Register()
	}
}

// Register adds the Argo executor to the engine. Runs still refuse to start
// unless WORKFLOW_ARGO_ENABLED=true.
func Register() { run.RegisterTaskRunner(Executor, &taskRunner{}) }

// Payload is the Argo task payload.
type Payload struct {
	TemplateName string            `json:"templateName" yaml:"templateName"`
	Parameters   map[string]string `json:"parameters,omitempty" yaml:"parameters,omitempty"`
}

// build makes the Workflow to submit. The namespace and service account are
// the operator's, never the caller's.
func (p *Payload) build() (*v1alpha1.Workflow, error) {
	if p.TemplateName == "" {
		return nil, fmt.Errorf("argo payload needs templateName")
	}
	if !templateName.MatchString(p.TemplateName) {
		return nil, fmt.Errorf("argo templateName %q is not a valid Kubernetes name", p.TemplateName)
	}
	wf := &v1alpha1.Workflow{
		ObjectMeta: meta.ObjectMeta{GenerateName: p.TemplateName + "-"},
	}
	wf.Spec.WorkflowTemplateRef = &v1alpha1.WorkflowTemplateRef{Name: p.TemplateName}
	names := make([]string, 0, len(p.Parameters))
	for k := range p.Parameters {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		wf.Spec.Arguments.Parameters = append(wf.Spec.Arguments.Parameters,
			v1alpha1.Parameter{Name: k, Value: v1alpha1.AnyStringPtr(p.Parameters[k])})
	}
	wf.Spec.ServiceAccountName = os.Getenv("WORKFLOW_ARGO_SERVICE_ACCOUNT")
	return wf, nil
}

// namespace is where workflows are created: the operator's setting, else the
// namespace this pod runs in, else "default".
func namespace() string {
	if ns := os.Getenv("WORKFLOW_ARGO_NAMESPACE"); ns != "" {
		return ns
	}
	if b, err := os.ReadFile(namespaceFile); err == nil {
		if ns := strings.TrimSpace(string(b)); ns != "" {
			return ns
		}
	}
	return "default"
}

type taskRunner struct{ task run.WorkflowTask }

func (*taskRunner) Name() string                   { return string(Executor) }
func (*taskRunner) ExpectedRuntime() time.Duration { return defaultRuntime }

// CanRetry is false: Argo retries inside the cluster (a template's own
// retryStrategy), so the engine adds no attempts of its own. A task can still
// ask for them with its own `retry` policy.
func (*taskRunner) CanRetry() bool                  { return false }
func (t *taskRunner) SetTask(task run.WorkflowTask) { t.task = task }
func (t *taskRunner) Monitor(w run.Workflow) error  { return t.run(w, true) }
func (t *taskRunner) Run(w run.Workflow) error      { return t.run(w, false) }

func (t *taskRunner) run(w run.Workflow, resume bool) error {
	if !Enabled() {
		return fmt.Errorf("the Argo executor is disabled; the operator must set WORKFLOW_ARGO_ENABLED=true")
	}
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
			return run.Permanent(err)
		}
		wf, err := p.build()
		if err != nil {
			return run.Permanent(err)
		}
		created, err := client.Create(ctx, wf, meta.CreateOptions{})
		if err != nil {
			err = fmt.Errorf("could not create argo workflow: %w", err)
			if apierrors.IsNotFound(err) || apierrors.IsInvalid(err) || apierrors.IsForbidden(err) ||
				apierrors.IsUnauthorized(err) || apierrors.IsBadRequest(err) {
				return run.Permanent(err) // retrying the same request cannot help
			}
			return err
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
		if run.IsCanceled(w) {
			// stop the cluster's work too (even with WORKFLOW_DEBUG: this is not a finished run)
			client.Delete(context.Background(), name, meta.DeleteOptions{})
			return run.Permanent(fmt.Errorf("argo workflow %s stopped: the workflow was canceled", name))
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
	return cs.ArgoprojV1alpha1().Workflows(namespace()), nil
}
