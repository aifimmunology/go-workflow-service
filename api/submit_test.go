package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/api"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/aifimmunology/go-workflow-service/store"
)

func count[T any](t *testing.T, s interlocutor.Store[T]) int {
	t.Helper()
	all, err := s.Find(context.Background(), interlocutor.Filter{}, interlocutor.Page{})
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

func empty(t *testing.T, st *store.Stores) {
	t.Helper()
	if n := count(t, st.Workflows) + count(t, st.Tasks) + count(t, st.Data); n != 0 {
		t.Fatalf("%d records left behind by a failed submission", n)
	}
}

func TestSubmitWorkflowWithTasksAndData(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	body := `{
	  "name": "submitted", "class": "demo",
	  "data": {"input": "x"},
	  "tasks": [
	    {"key": "second", "executor": "HTTP", "dependsOn": ["first"], "payload": {"url": "http://example.com/2"}},
	    {"key": "first",  "executor": "HTTP", "payload": {"url": "http://example.com/1"},
	     "data": {"seed": 1}}
	  ]}`
	w := do(t, h, "POST", "/workflow", "", body)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	var wf model.Workflow
	json.Unmarshal(w.Body.Bytes(), &wf)
	if wf.Status != model.StatusReady {
		t.Errorf("status not defaulted: %q", wf.Status)
	}
	if len(wf.TaskIds) != 2 || wf.DataId.String() == "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("ids not filled in: %+v", wf)
	}
	if len(wf.Tasks) != 0 || len(wf.Data) != 0 || strings.Contains(w.Body.String(), `"tasks"`) {
		t.Errorf("inline tasks/data echoed back: %s", w.Body)
	}
	// created in dependency order, each pointing back at the workflow
	first, _ := st.Tasks.Get(context.Background(), wf.TaskIds[0])
	second, _ := st.Tasks.Get(context.Background(), wf.TaskIds[1])
	if first.Key != "first" || second.Key != "second" {
		t.Errorf("tasks not created in dependency order: %s, %s", first.Key, second.Key)
	}
	for _, task := range []*model.Task{first, second} {
		if task.WorkflowId != wf.Id {
			t.Errorf("task %s has workflowId %s, want %s", task.Key, task.WorkflowId, wf.Id)
		}
		if task.Status != model.StatusReady || task.ExpectedRunMinutes == 0 {
			t.Errorf("task %s defaults not set: %s %d", task.Key, task.Status, task.ExpectedRunMinutes)
		}
	}
	if first.OutputDataId.String() == "00000000-0000-0000-0000-000000000000" {
		t.Error("task data was not created")
	}
	d, err := st.Data.Get(context.Background(), wf.DataId)
	if err != nil || d.D["input"] != "x" || d.Class != "demo" {
		t.Errorf("workflow data: %+v %v", d, err)
	}
}

func TestSubmitFailuresLeaveNothingBehind(t *testing.T) {
	cases := map[string]struct {
		path, body string
		want       int
	}{
		"unknown executor on second task": {"/workflow", `{"name":"w","data":{"a":1},"tasks":[
			{"key":"ok","executor":"HTTP","data":{"b":2}},{"key":"bad","executor":"Nope"}]}`, 400},
		"dependency cycle": {"/workflow", `{"name":"w","tasks":[
			{"key":"a","executor":"HTTP","dependsOn":["b"]},{"key":"b","executor":"HTTP","dependsOn":["a"]}]}`, 400},
		"unknown dependency": {"/workflow", `{"name":"w","tasks":[{"key":"a","executor":"HTTP","dependsOn":["zzz"]}]}`, 400},
		"task without key":   {"/workflow", `{"name":"w","tasks":[{"executor":"HTTP"}]}`, 422},
		"bad workflow status": {"/workflow", `{"name":"w","status":"Running","tasks":[
			{"key":"a","executor":"HTTP","data":{"x":1}}]}`, 422},
		"task with a bad status": {"/workflow", `{"name":"w","tasks":[{"key":"t","executor":"HTTP","status":"Weird","data":{"x":1}}]}`, 422},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			st := newStores(t)
			h := api.NewRouter(run.NewEngine(st))
			w := do(t, h, "POST", tc.path, "", tc.body)
			if w.Code != tc.want {
				t.Fatalf("got %d, want %d: %s", w.Code, tc.want, w.Body)
			}
			empty(t, st)
		})
	}
}

func TestFailedWorkflowCreateRollsBackTasks(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	id := "6d5c1c0e-0000-4000-8000-000000000001"
	ok := `{"id":"` + id + `","name":"w","tasks":[{"key":"a","executor":"HTTP","data":{"x":1}}]}`
	if w := do(t, h, "POST", "/workflow", "", ok); w.Code != 201 {
		t.Fatalf("first create: %d %s", w.Code, w.Body)
	}
	before := count(t, st.Tasks) + count(t, st.Data)
	// same workflow id again: the workflow insert fails after its task and data were created
	dup := `{"id":"` + id + `","name":"w2","tasks":[{"key":"b","executor":"HTTP","data":{"y":2}}],"data":{"z":3}}`
	if w := do(t, h, "POST", "/workflow", "", dup); w.Code < 400 {
		t.Fatalf("duplicate id accepted: %d %s", w.Code, w.Body)
	}
	if after := count(t, st.Tasks) + count(t, st.Data); after != before {
		t.Fatalf("failed create left %d orphan task/data records", after-before)
	}
}

func TestResumeAndResetEndpoints(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	body := `{"name":"r","tasks":[{"key":"a","executor":"HTTP","payload":{"url":"http://example.com"}}]}`
	w := do(t, h, "POST", "/workflow", "", body)
	var wf model.Workflow
	json.Unmarshal(w.Body.Bytes(), &wf)

	// no monitor is running here, so the workflow just sits in the state we put it in
	set := func(status model.Status) {
		t.Helper()
		if _, err := st.Workflows.Update(context.Background(), wf.Id,
			interlocutor.Patch{"status": status}, nil); err != nil {
			t.Fatal(err)
		}
	}
	// a Ready workflow can't be resumed
	if w := do(t, h, "POST", "/workflow/"+wf.Id.String()+"/resume", "", ""); w.Code != http.StatusConflict {
		t.Errorf("resume of a Ready workflow: %d %s", w.Code, w.Body)
	}
	set(model.StatusHardFailed)
	w = do(t, h, "POST", "/workflow/"+wf.Id.String()+"/resume", "", "")
	if w.Code != http.StatusOK {
		t.Fatalf("resume: %d %s", w.Code, w.Body)
	}
	var out map[string]any
	json.Unmarshal(w.Body.Bytes(), &out)
	if out["status"] != "Ready" {
		t.Errorf("resume left status %v", out["status"])
	}
	if _, leaked := out["claimedBy"]; leaked {
		t.Errorf("lease fields leaked: %s", w.Body)
	}
	set(model.StatusSucceeded)
	if w := do(t, h, "POST", "/workflow/"+wf.Id.String()+"/reset", "", ""); w.Code != http.StatusOK {
		t.Errorf("reset: %d %s", w.Code, w.Body)
	}
	if w := do(t, h, "POST", "/workflow/00000000-0000-0000-0000-000000000001/reset", "", ""); w.Code != http.StatusNotFound {
		t.Errorf("reset of unknown workflow: %d", w.Code)
	}
	if w := do(t, h, "POST", "/workflow/nope/reset", "", ""); w.Code != http.StatusBadRequest {
		t.Errorf("reset with bad id: %d", w.Code)
	}
}

const sampleYAML = `
name: sample-${sample}
class: demo
tasks:
  - key: fetch
    executor: HTTP
    retry: {maxAttempts: 2}
    payload:
      url: http://example.com/${sample}
  - key: sub
    executor: Workflow
    dependsOn: [fetch]
    payload:
      workflow:
        name: per-sample
        tasks:
          - key: inner
            executor: HTTP
            payload:
              url: http://example.com/${sample}/inner
`

func TestSubmitYAML(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))

	w := do(t, h, "POST", "/workflow/submit?var.sample=s1", "", sampleYAML)
	if w.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", w.Code, w.Body)
	}
	var wf model.Workflow
	json.Unmarshal(w.Body.Bytes(), &wf)
	if wf.Name != "sample-s1" || wf.Status != model.StatusReady || len(wf.TaskIds) != 2 {
		t.Errorf("workflow: %+v", wf)
	}
	if strings.Contains(w.Body.String(), "claimedBy") {
		t.Errorf("lease fields leaked: %s", w.Body)
	}
	// parent + inline child: two workflows, three tasks
	if n := count(t, st.Workflows); n != 2 {
		t.Errorf("%d workflows, want 2 (the parent and its inline child)", n)
	}
	if n := count(t, st.Tasks); n != 3 {
		t.Errorf("%d tasks, want 3", n)
	}
}

func TestSubmitYAMLRejectsBadDefinitions(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	for name, c := range map[string]struct{ path, body, want string }{
		"missing variable":  {"/workflow/submit", sampleYAML, "template variables"},
		"misspelt field":    {"/workflow/submit", "name: x\ntaks: []\n", "taks"},
		"unknown executor":  {"/workflow/submit", "name: x\ntasks:\n  - key: a\n    executor: Nope\n", "Nope"},
		"inner bad payload": {"/workflow/submit?var.sample=s", strings.Replace(sampleYAML, "executor: HTTP\n            payload", "executor: Nope\n            payload", 1), "inline workflow per-sample"},
		"not yaml":          {"/workflow/submit", "a: [unterminated", "invalid"},
	} {
		w := do(t, h, "POST", c.path, "", c.body)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), c.want) {
			t.Errorf("%s: %d %s (want 400 mentioning %q)", name, w.Code, w.Body, c.want)
		}
	}
	empty(t, st)
	big := do(t, h, "POST", "/workflow/submit", "", "name: "+strings.Repeat("x", 2<<20))
	if big.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized definition: %d", big.Code)
	}
}

func TestSubmitYAMLDryRun(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	w := do(t, h, "POST", "/workflow/submit?dryRun=true&var.sample=s2", "", sampleYAML)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"valid":true`) ||
		!strings.Contains(w.Body.String(), "http://example.com/s2/inner") {
		t.Fatalf("dry run: %d %s", w.Code, w.Body)
	}
	empty(t, st)
	bad := do(t, h, "POST", "/workflow/submit?dryRun=true", "", "name: x\ntasks:\n  - key: a\n    executor: Nope\n")
	if bad.Code != http.StatusBadRequest {
		t.Errorf("dry run of an invalid definition: %d %s", bad.Code, bad.Body)
	}
	empty(t, st)
}

func TestPauseAndCancelEndpoints(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	w := do(t, h, "POST", "/workflow/submit?var.sample=s1", "", sampleYAML)
	if w.Code != http.StatusCreated {
		t.Fatalf("submit: %d %s", w.Code, w.Body)
	}
	var wf model.Workflow
	json.Unmarshal(w.Body.Bytes(), &wf)
	post := func(path string) (int, map[string]any) {
		t.Helper()
		w := do(t, h, "POST", path, "", "")
		var out map[string]any
		json.Unmarshal(w.Body.Bytes(), &out)
		if strings.Contains(w.Body.String(), "claimedBy") {
			t.Errorf("lease fields leaked from %s: %s", path, w.Body)
		}
		return w.Code, out
	}
	base := "/workflow/" + wf.Id.String()

	if code, out := post(base + "/pause"); code != 200 || out["status"] != "Paused" {
		t.Fatalf("pause: %d %v", code, out)
	}
	if code, _ := post(base + "/pause"); code != http.StatusConflict {
		t.Errorf("pausing a paused workflow: %d", code)
	}
	if code, out := post(base + "/resume"); code != 200 || out["status"] != "Ready" {
		t.Fatalf("resume of a paused workflow: %d %v", code, out)
	}
	if code, out := post(base + "/cancel"); code != 200 || out["status"] != "Canceled" {
		t.Fatalf("cancel: %d %v", code, out)
	}
	if code, _ := post(base + "/cancel"); code != http.StatusConflict {
		t.Errorf("canceling a canceled workflow: %d", code)
	}
	if code, _ := post(base + "/pause"); code != http.StatusConflict {
		t.Errorf("pausing a canceled workflow: %d", code)
	}
	if code, out := post(base + "/resume"); code != 200 || out["status"] != "Ready" {
		t.Errorf("resume of a canceled workflow: %d %v", code, out)
	}
	for _, op := range []string{"pause", "cancel", "resume", "reset"} {
		if code, _ := post("/workflow/00000000-0000-0000-0000-000000000001/" + op); code != http.StatusNotFound {
			t.Errorf("%s of an unknown workflow: %d", op, code)
		}
		if code, _ := post("/workflow/nope/" + op); code != http.StatusBadRequest {
			t.Errorf("%s with a bad id: %d", op, code)
		}
	}

	// the sample has an inline sub-workflow: it takes no orders of its own
	all, _ := st.Workflows.Find(context.Background(), interlocutor.Filter{}, interlocutor.Page{})
	var child *model.Workflow
	for i := range all {
		if strings.HasPrefix(all[i].Class, "child-workflow-") {
			child = &all[i]
		}
	}
	if child == nil {
		t.Fatal("no sub-workflow was created")
	}
	for _, op := range []string{"pause", "cancel", "resume", "reset"} {
		if code, _ := post("/workflow/" + child.Id.String() + "/" + op); code != http.StatusConflict {
			t.Errorf("%s of a sub-workflow: %d, want 409", op, code)
		}
	}
	if got, _ := st.Workflows.Get(context.Background(), child.Id); got.Status != model.StatusPaused {
		t.Errorf("a refused request changed the sub-workflow: %s", got.Status)
	}
}
