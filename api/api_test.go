package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aifimmunology/go-workflow-service/api"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/aifimmunology/go-workflow-service/store"
	"github.com/google/uuid"
)

func do(t *testing.T, h http.Handler, method, path, _, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func newStores(t *testing.T) *store.Stores {
	s, err := store.OpenSQLite(t.TempDir() + "/wf.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// Workflows are created whole (with their tasks and data) and read back from
// the workflow, task and data endpoints.
func TestRoundTrip(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))

	// task validation happens as part of creating the workflow
	if w := do(t, h, "POST", "/workflow", "", `{"name":"w","tasks":[{}]}`); w.Code != 400 && w.Code != 422 {
		t.Fatalf("task without key should fail validation, got %d %s", w.Code, w.Body)
	}
	wid := uuid.New()
	body := `{"id":"` + wid.String() + `","name":"w","tags":{"a":"b"},"data":{"k":"v"},"tasks":[
		{"key":"build","executor":"HTTP","dependsOn":["a","b"],"tags":{"k":"v"},
		 "payload":{"x":[1,2]},"data":{"seed":1}},
		{"key":"a","executor":"HTTP"},{"key":"b","executor":"HTTP"}]}`
	if w := do(t, h, "POST", "/workflow", "", body); w.Code != 201 {
		t.Fatalf("create workflow: %d %s", w.Code, w.Body)
	}

	stored, err := st.Workflows.Get(context.Background(), wid)
	if err != nil || len(stored.TaskIds) != 3 {
		t.Fatalf("stored workflow: %+v %v", stored, err)
	}
	var tid uuid.UUID
	for _, id := range stored.TaskIds {
		if tk, _ := st.Tasks.Get(context.Background(), id); tk.Key == "build" {
			tid = id
		}
	}
	var got map[string]any
	json.Unmarshal(do(t, h, "GET", "/task/"+tid.String(), "", "").Body.Bytes(), &got)
	if got["status"] != "Ready" || got["key"] != "build" || got["workflowId"] != wid.String() {
		t.Fatalf("unexpected task: %v", got)
	}
	if d := got["dependsOn"].([]any); len(d) != 2 {
		t.Fatalf("dependsOn lost: %v", got)
	}
	if got["payload"].(map[string]any)["x"] == nil {
		t.Fatalf("payload lost: %v", got)
	}
	// the task's data and the workflow's data were created with them
	if w := do(t, h, "GET", "/data/"+got["outputDataId"].(string), "", ""); w.Code != 200 || !strings.Contains(w.Body.String(), `"seed"`) {
		t.Fatalf("task data: %d %s", w.Code, w.Body)
	}
	// list and filter are reads
	w := do(t, h, "POST", "/task/filter", "", `{"filter":{"key":"build"}}`)
	var list []map[string]any
	json.Unmarshal(w.Body.Bytes(), &list)
	if w.Code != 200 || len(list) != 1 || list[0]["id"] != tid.String() {
		t.Fatalf("filter: %d %s", w.Code, w.Body)
	}
	for _, path := range []string{"/workflow", "/task", "/data", "/workflow/" + wid.String(), "/workflow/" + wid.String() + "/full"} {
		if w := do(t, h, "GET", path, "", ""); w.Code != 200 {
			t.Errorf("GET %s: %d %s", path, w.Code, w.Body)
		}
	}
}

// The service creates workflows and reads everything; it serves no other way
// to change a record, because the engine is the only thing that should.
func TestOnlyCreateAndReadAreServed(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	wid := uuid.New()
	w := do(t, h, "POST", "/workflow", "", `{"id":"`+wid.String()+`","name":"w","data":{"a":1},"tasks":[
		{"key":"t","executor":"HTTP","data":{"b":2}}]}`)
	if w.Code != 201 {
		t.Fatalf("setup: %d %s", w.Code, w.Body)
	}
	stored, _ := st.Workflows.Get(context.Background(), wid)
	tid := stored.TaskIds[0]
	task, _ := st.Tasks.Get(context.Background(), tid)
	did := task.OutputDataId
	before := count(t, st.Workflows) + count(t, st.Tasks) + count(t, st.Data)

	for _, c := range []struct{ method, path, body string }{
		{"PUT", "/workflow/" + wid.String(), `{"name":"renamed","status":"Succeeded"}`},
		{"DELETE", "/workflow/" + wid.String(), ``},
		{"POST", "/task", `{"key":"x","executor":"HTTP"}`},
		{"PUT", "/task/" + tid.String(), `{"status":"Succeeded"}`},
		{"DELETE", "/task/" + tid.String(), ``},
		{"POST", "/data", `{"d":{"k":"v"}}`},
		{"PUT", "/data/" + did.String(), `{"d":{"k":"changed"}}`},
		{"DELETE", "/data/" + did.String(), ``},
	} {
		if w := do(t, h, c.method, c.path, "", c.body); w.Code != 405 {
			t.Errorf("%s %s: %d %s, want 405", c.method, c.path, w.Code, w.Body)
		}
	}
	if after := count(t, st.Workflows) + count(t, st.Tasks) + count(t, st.Data); after != before {
		t.Errorf("a forbidden request changed the number of records: %d -> %d", before, after)
	}
	if got, _ := st.Workflows.Get(context.Background(), wid); got.Name != "w" || got.Status != model.StatusReady {
		t.Errorf("a forbidden request changed the workflow: %+v", got)
	}
	if got, _ := st.Tasks.Get(context.Background(), tid); got.Status != model.StatusReady {
		t.Errorf("a forbidden request changed the task: %+v", got)
	}
	// and reads, including filter, still work on all three
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/workflow", ""}, {"GET", "/workflow/" + wid.String(), ""}, {"POST", "/workflow/filter", `{"filter":{}}`},
		{"GET", "/task", ""}, {"GET", "/task/" + tid.String(), ""}, {"POST", "/task/filter", `{"filter":{}}`},
		{"GET", "/data", ""}, {"GET", "/data/" + did.String(), ""}, {"POST", "/data/filter", `{"filter":{}}`},
	} {
		if w := do(t, h, c.method, c.path, "", c.body); w.Code != 200 {
			t.Errorf("%s %s: %d %s", c.method, c.path, w.Code, w.Body)
		}
	}
}

func TestUI(t *testing.T) {
	h := api.NewRouter(run.NewEngine(newStores(t)))
	id := uuid.New().String()
	if w := do(t, h, "GET", "/ui/", "", ""); w.Code != 200 || !strings.Contains(w.Body.String(), "/events") {
		t.Fatalf("ui index: %d", w.Code)
	}
	w := do(t, h, "GET", "/ui/flow/"+id, "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), id) {
		t.Fatalf("flowchart: %d", w.Code)
	}
	if strings.Contains(w.Body.String(), "/workflow/workflow/") || strings.Contains(w.Body.String(), "/workflow/logs/") {
		t.Fatal("flowchart still uses the old URL scheme")
	}
}

func TestLeaseFieldsAreHiddenAndNotSettable(t *testing.T) {
	st := newStores(t)
	h := api.NewRouter(run.NewEngine(st))
	id := uuid.New().String()
	// a client trying to pre-claim a workflow on create
	w := do(t, h, "POST", "/workflow", "", `{"id":"`+id+`","name":"w","claimedBy":"me","leaseUntil":"2999-01-01T00:00:00Z"}`)
	if w.Code != 201 {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	check := func(body string) {
		t.Helper()
		if strings.Contains(body, "claimedBy") || strings.Contains(body, "leaseUntil") {
			t.Fatalf("lease fields leaked: %s", body)
		}
	}
	check(w.Body.String())
	check(do(t, h, "GET", "/workflow/"+id, "", "").Body.String())
	check(do(t, h, "GET", "/workflow", "", "").Body.String())
	check(do(t, h, "GET", "/workflow/"+id+"/full", "", "").Body.String())
	// the client's attempt did not take effect: the stored workflow is unclaimed
	stored, err := st.Workflows.Get(context.Background(), uuid.MustParse(id))
	if err != nil {
		t.Fatal(err)
	}
	if stored.ClaimedBy != "" || stored.LeaseUntil == nil || stored.LeaseUntil.Year() > 1971 {
		t.Fatalf("client set lease fields: %q %v", stored.ClaimedBy, stored.LeaseUntil)
	}
}
