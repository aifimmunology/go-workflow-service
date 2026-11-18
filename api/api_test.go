package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aifimmunology/go-workflow-service/api"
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

func TestRoundTrip(t *testing.T) {
	h := api.NewRouter(run.NewEngine(newStores(t)))

	// task validation
	if w := do(t, h, "POST", "/task", "", `{}`); w.Code != 400 && w.Code != 422 {
		t.Fatalf("task without key should fail validation, got %d %s", w.Code, w.Body)
	}
	tid := uuid.New()
	w := do(t, h, "POST", "/task", "", `{"id":"`+tid.String()+`","key":"build","executor":"HTTP","dependsOn":["a","b"],"tags":{"k":"v"},"payload":{"x":[1,2]}}`)
	if w.Code != 201 {
		t.Fatalf("create task: %d %s", w.Code, w.Body)
	}
	var got map[string]any
	json.Unmarshal(do(t, h, "GET", "/task/"+tid.String(), "", "").Body.Bytes(), &got)
	if got["status"] != "Ready" || got["key"] != "build" {
		t.Fatalf("unexpected task: %v", got)
	}
	if d := got["dependsOn"].([]any); len(d) != 2 {
		t.Fatalf("dependsOn lost: %v", got)
	}
	if got["payload"].(map[string]any)["x"] == nil {
		t.Fatalf("payload lost: %v", got)
	}

	// sparse update
	if w := do(t, h, "PUT", "/task/"+tid.String(), "", `{"status":"Running","canFail":true}`); w.Code != 200 {
		t.Fatalf("update: %d %s", w.Code, w.Body)
	}
	// filter (what run.* does via POST .../filter)
	w = do(t, h, "POST", "/task/filter", "", `{"filter":{"status":"Running"}}`)
	var list []map[string]any
	json.Unmarshal(w.Body.Bytes(), &list)
	if w.Code != 200 || len(list) != 1 || list[0]["canFail"] != true || list[0]["key"] != "build" {
		t.Fatalf("filter: %d %s", w.Code, w.Body)
	}

	// workflow + data
	wid := uuid.New()
	if w := do(t, h, "POST", "/workflow", "", `{"id":"`+wid.String()+`","name":"w","taskIds":["`+tid.String()+`"],"tags":{"a":"b"}}`); w.Code != 201 {
		t.Fatalf("create workflow: %d %s", w.Code, w.Body)
	}
	if w := do(t, h, "POST", "/data", "", `{"d":{"k":"v"}}`); w.Code != 201 || !strings.Contains(w.Body.String(), "_unclassified") {
		t.Fatalf("create data: %d %s", w.Code, w.Body)
	}
	if w := do(t, h, "DELETE", "/task/"+tid.String(), "", ""); w.Code != 204 {
		t.Fatalf("delete: %d", w.Code)
	}
	if w := do(t, h, "GET", "/task/"+tid.String(), "", ""); w.Code != 404 {
		t.Fatalf("after delete: %d", w.Code)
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

func TestLeaseFieldsAreHiddenAndReadOnly(t *testing.T) {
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
	// ...and on update
	w = do(t, h, "PUT", "/workflow/"+id, "", `{"claimedBy":"me","name":"renamed"}`)
	if w.Code != 200 {
		t.Fatalf("update: %d %s", w.Code, w.Body)
	}
	check(w.Body.String())
	check(do(t, h, "GET", "/workflow/"+id, "", "").Body.String())
	check(do(t, h, "GET", "/workflow", "", "").Body.String())
	check(do(t, h, "GET", "/workflow/"+id+"/full", "", "").Body.String())
	// neither client write took effect: the stored workflow is unclaimed
	stored, err := st.Workflows.Get(context.Background(), uuid.MustParse(id))
	if err != nil {
		t.Fatal(err)
	}
	if stored.ClaimedBy != "" || stored.LeaseUntil == nil || stored.LeaseUntil.Year() > 1971 {
		t.Fatalf("client set lease fields: %q %v", stored.ClaimedBy, stored.LeaseUntil)
	}
}
