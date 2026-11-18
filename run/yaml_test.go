package run

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	workflow "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

var wsayName = "Whalesay Lambda Workflow"

func TestReplaceTemplateVars(t *testing.T) {
	inputContents, err := os.ReadFile("../yaml/complexWithMaps.yaml")
	if err != nil {
		t.Fatal(err)
		return
	}

	generatedContents, err := ReplaceTemplateVarsOptimized(
		inputContents,
		map[string]any{
			"workflowClass":   "demo test",
			"traceId":         uuid.MustParse("259c1586-bbc7-441b-aaa2-5ad6b3bc6cb0"),
			"accountGuid":     uuid.MustParse("b7b733db-cba2-4f28-b663-557d58d9092a"),
			"projectGuid":     uuid.MustParse("2002a767-2573-4b35-a1b4-886aefc26c69"),
			"user":            "user@example.com",
			"scheme":          "https",
			"host":            "example.com",
			"appImages":       []string{"a", "b"},
			"redeploy":        "false",
			"rebuild":         "true",
			"fuseBucket":      "a bucket",
			"fusePath":        "a path",
			"dataSourceFiles": []string{"c", "d", "e"},
			"memory":          "10g",
			"dataMountPath":   "/input",
			"plzWork":         map[string]any{"stuff": "things", "and": 25},
		},
	)

	if err != nil {
		t.Fatal(err)
		return
	}

	expectedContents, err := os.ReadFile("../yaml/expectedComplexWithMaps.yaml")
	if err != nil {
		t.Fatal(err)
		return
	}

	if strings.TrimSpace(string(generatedContents)) != strings.TrimSpace(string(expectedContents)) {
		t.Fatal("generated workflow doesn't match expected workflow")
		return
	}
}

func TestRuntimeVarReplacement(t *testing.T) {
	final_summary := "In summary: stoat"
	base_val := "Surprisingly, stoat"
	if wkfl, we := testEng.SubmitWorkflowFromYaml("../yaml/complex.yaml", map[string]any{
		"base_val": base_val,
		"user": map[string]any{
			"name": "stoat",
			"id":   "stoat1",
		}}); we != nil {
		t.Error(we)
	} else if loaded, e := testEng.GetWorkflow(wkfl.Id); e != nil {
		t.Error(e)
	} else if tasks, te := loaded.WorkflowTasks(); te != nil {
		t.Error(te)
	} else {
		//fill in what we can. We expect init & compute to be fine and finalize to fail
		for _, task := range tasks {
			e := updateTemplateVars(loaded, task.Key())
			if task.Key() == "finalize" {
				if e == nil {
					t.Errorf("Updating finalize task should have failed")
				}
			} else if e != nil {
				t.Error(e)
			}
		}
		//load the compute task and add a tag
		if comptask, e := loaded.GetTask("compute"); e != nil {
			t.Error(e)
		} else {
			comptask.SetTag("final_summary", final_summary)
		}
		//also add a user tag that looks like a var but is actually just a tag
		//to make sure it doesn't throw us
		if ftask, e := loaded.GetTask("finalize"); e != nil {
			t.Error(e)
		} else {
			ftask.SetTag("user", "${this.isactuallyabashvar}")
		}
		//update the finalize task, which depends on the compute task's tag
		if e := updateTemplateVars(loaded, "finalize"); e != nil {
			t.Error(e)
		}
		if comptask, ce := loaded.GetTask("compute"); ce != nil {
			t.Error(ce)
		} else {
			payload := map[string]any{}
			if e := comptask.LoadConfig(&payload); e != nil {
				t.Error(e)
			}
			checkPayload(payload, t, "computed", base_val)
			checkPayload(payload, t, "userName", "stoat")
		}
		if fintask, fe := loaded.GetTask("finalize"); fe != nil {
			t.Error(fe)
		} else {
			payload := map[string]any{}
			if e := fintask.LoadConfig(&payload); e != nil {
				t.Error(e)
			}
			checkPayload(payload, t, "summary", fmt.Sprintf("Final value is: %s", final_summary))
			checkPayload(payload, t, "details", base_val)
			checkPayload(payload, t, "user", "stoat")
		}
	}
}

func TestSubmitWorkflowFromYaml_HTTP(t *testing.T) {
	w, err := testEng.SubmitWorkflowFromYaml("../yaml/http.yaml", map[string]any{"hook_name": "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if w.Id == uuid.Nil {
		t.Fatal("workflow from yaml didn't have a valid ID")
	}
	if w.Status != workflow.StatusPaused {
		t.Errorf("status %s, expected %s", w.Status, workflow.StatusPaused)
	}
	tasks, te := testEng.getTasksForWorkflow(w)
	if te != nil {
		t.Fatal(te)
	}
	if len(tasks) != 1 || tasks[0].Key != "ping" || tasks[0].Executor != workflow.HTTPExecutor {
		t.Fatalf("unexpected tasks: %+v", tasks)
	}
	payload := HttpTaskPayload{}
	if e := testEng.NewWorkflowTask(&tasks[0]).LoadConfig(&payload); e != nil {
		t.Fatal(e)
	}
	if payload.URL != "https://example.com/hooks/demo" {
		t.Errorf("template var not applied: %s", payload.URL)
	}
	// ${WORKFLOW_SECRET_*} is left for the runner to resolve at request time
	if payload.Headers["Authorization"] != "Bearer $WORKFLOW_SECRET_EXAMPLE_TOKEN" {
		t.Errorf("secret reference was rewritten: %v", payload.Headers)
	}
	if testEng.defaultMonitor().hasCache(w.Id.String()) {
		t.Errorf("paused workflow should not be in the running cache")
	}
}

func checkPayload(payload map[string]any, t *testing.T, key string, expected any) {
	if v, has := payload[key]; !has {
		t.Errorf("payload was missing %s key", key)
	} else if v != expected {
		t.Errorf("%s key was %v instead of %v", key, v, expected)
	}
}

// Every example definition we ship must parse strictly: no unknown fields.
func TestExampleDefinitionsParse(t *testing.T) {
	files, _ := filepath.Glob("../yaml/*.yaml")
	if len(files) == 0 {
		t.Fatal("no example definitions found")
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		vars := map[string]any{}
		for _, m := range variableRegex.FindAllStringSubmatch(string(raw), -1) {
			if !isValidRuntimeVar(m[1]) {
				vars[m[1]] = "x"
			}
		}
		if _, err := ParseWorkflowYAML(raw, vars); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

func TestParseWorkflowYAMLIsStrict(t *testing.T) {
	good := "name: n\ntasks:\n  - key: a\n    executor: HTTP\n    payload: {url: \"http://x/${who}\"}\n    retry: {maxAttempts: 2}\n"
	wf, err := ParseWorkflowYAML([]byte(good), map[string]any{"who": "bob"})
	if err != nil || len(wf.Tasks) != 1 || wf.Tasks[0].Retry == nil || wf.Tasks[0].Retry.MaxAttempts != 2 {
		t.Fatalf("good definition: %+v %v", wf, err)
	}
	if p, _ := wf.Tasks[0].Payload.(map[string]any); p["url"] != "http://x/bob" {
		t.Errorf("variable not replaced: %v", wf.Tasks[0].Payload)
	}
	// JSON is YAML
	if _, err := ParseWorkflowYAML([]byte(`{"name":"j","tasks":[{"key":"a","executor":"HTTP"}]}`), nil); err != nil {
		t.Errorf("JSON should parse: %v", err)
	}
	for name, bad := range map[string]string{
		"misspelt task field":     "name: n\ntasks:\n  - key: a\n    executor: HTTP\n    dependOn: [b]\n",
		"misspelt workflow field": "name: n\ntaks: []\n",
		"engine-owned field":      "name: n\nclaimedBy: me\n",
		"unknown variable":        "name: ${nope}\n",
		"not a mapping":           "- a\n- b\n",
	} {
		if _, err := ParseWorkflowYAML([]byte(bad), nil); err == nil {
			t.Errorf("%s should be rejected", name)
		}
	}
	// run-time variables are left for run time
	rt := "name: n\ntasks:\n  - key: a\n    executor: HTTP\n    payload: {url: \"http://x/${workflow.data.id}\"}\n"
	if _, err := ParseWorkflowYAML([]byte(rt), nil); err != nil {
		t.Errorf("run-time variable should be allowed: %v", err)
	}
}
