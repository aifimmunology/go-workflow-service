package argo

import "testing"

func TestPayloadBuild(t *testing.T) {
	p := Payload{
		Workflow: map[string]any{
			"apiVersion": "argoproj.io/v1alpha1", "kind": "Workflow",
			"metadata": map[string]any{"generateName": "hello-"},
			"spec": map[string]any{"entrypoint": "main", "templates": []any{
				map[string]any{"name": "main", "container": map[string]any{"image": "busybox"}}}},
		},
		Parameters:     map[string]string{"b": "2", "a": "1"},
		ServiceAccount: "sa",
	}
	wf, err := p.build()
	if err != nil {
		t.Fatal(err)
	}
	ps := wf.Spec.Arguments.Parameters
	if len(ps) != 2 || ps[0].Name != "a" || ps[1].GetValue() != "2" {
		t.Errorf("parameters: %+v", ps)
	}
	if wf.Spec.ServiceAccountName != "sa" || wf.Spec.Entrypoint != "main" {
		t.Errorf("spec: %+v", wf.Spec)
	}
	if _, err := (&Payload{}).build(); err == nil {
		t.Error("empty payload should fail")
	}
}
