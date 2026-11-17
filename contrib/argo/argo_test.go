package argo

import "testing"

func TestPayloadBuild(t *testing.T) {
	t.Setenv("WORKFLOW_ARGO_SERVICE_ACCOUNT", "ops-sa")
	p := Payload{TemplateName: "align-reads", Parameters: map[string]string{"b": "2", "a": "1"}}
	wf, err := p.build()
	if err != nil {
		t.Fatal(err)
	}
	ps := wf.Spec.Arguments.Parameters
	if len(ps) != 2 || ps[0].Name != "a" || ps[1].GetValue() != "2" {
		t.Errorf("parameters: %+v", ps)
	}
	if wf.Spec.WorkflowTemplateRef == nil || wf.Spec.WorkflowTemplateRef.Name != "align-reads" {
		t.Errorf("template ref: %+v", wf.Spec.WorkflowTemplateRef)
	}
	if wf.Spec.ServiceAccountName != "ops-sa" {
		t.Errorf("service account should come from the operator: %q", wf.Spec.ServiceAccountName)
	}
	if len(wf.Spec.Templates) != 0 || wf.Namespace != "" {
		t.Error("payload must not be able to supply templates or a namespace")
	}
}

func TestPayloadRejectsBadInput(t *testing.T) {
	for _, name := range []string{"", "Has Caps", "../x", "a/b", "-x"} {
		if _, err := (&Payload{TemplateName: name}).build(); err == nil {
			t.Errorf("templateName %q should be rejected", name)
		}
	}
}

func TestDisabledByDefault(t *testing.T) {
	t.Setenv("WORKFLOW_ARGO_ENABLED", "")
	if Enabled() {
		t.Fatal("must be disabled unless explicitly enabled")
	}
	err := (&taskRunner{}).Run(nil)
	if err == nil {
		t.Fatal("run must refuse when disabled")
	}
	t.Setenv("WORKFLOW_ARGO_ENABLED", "true")
	if !Enabled() {
		t.Fatal("should be enabled")
	}
}

func TestNamespaceOverride(t *testing.T) {
	t.Setenv("WORKFLOW_ARGO_NAMESPACE", "ops")
	if namespace() != "ops" {
		t.Errorf("namespace: %s", namespace())
	}
}
