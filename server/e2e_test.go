package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aifimmunology/go-workflow-service/api"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/aifimmunology/go-workflow-service/store"
)

// End to end: SQLite store, the engine monitoring it, an HTTP task against a
// fake upstream, and the REST API reporting the result.
func TestWorkflowRunsEndToEnd(t *testing.T) {
	var gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"answer": 42}`))
	}))
	defer upstream.Close()
	t.Setenv("WORKFLOW_SECRET_TOKEN", "sekret")
	t.Setenv("WORKFLOW_HTTP_ALLOWED_HOSTS", "127.0.0.1")

	s, err := store.OpenSQLite(t.TempDir() + "/e2e.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	eng := run.NewEngine(s)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.RunMonitor(ctx, "e2e")
	h := api.NewRouter(eng)

	wf := model.Workflow{Name: "e2e", Class: "e2e", Tasks: []model.Task{{
		Key: "call", Executor: model.HTTPExecutor, TimeoutMinutes: 1,
		Payload: map[string]any{
			"url":     upstream.URL,
			"headers": map[string]string{"Authorization": "Bearer $WORKFLOW_SECRET_TOKEN"},
		}}}}
	if err := eng.SubmitWorkflow(&wf); err != nil {
		t.Fatal(err)
	}

	var status string
	for i := 0; i < 100 && status != "Succeeded"; i++ {
		time.Sleep(100 * time.Millisecond)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/workflow/"+wf.Id.String(), nil))
		var got map[string]any
		json.Unmarshal(w.Body.Bytes(), &got)
		status, _ = got["status"].(string)
	}
	if status != "Succeeded" {
		t.Fatalf("workflow ended %q", status)
	}
	if gotAuth != "Bearer sekret" {
		t.Errorf("secret header not expanded: %q", gotAuth)
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/workflow/"+wf.Id.String()+"/full", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"answer":42`) {
		t.Errorf("full: %d %s", w.Code, w.Body)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/task/"+wf.TaskIds[0].String()+"/logs", nil))
	if w.Code != 200 {
		t.Errorf("logs: %d %s", w.Code, w.Body)
	}
}

// A workflow created over REST must start promptly even when the monitor has
// been idle (its poll delay backs off to minutes), not at the next poll.
func TestRESTCreateWakesIdleMonitor(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{}`))
	}))
	defer upstream.Close()
	t.Setenv("WORKFLOW_HTTP_ALLOWED_HOSTS", "127.0.0.1")

	s, err := store.OpenSQLite(t.TempDir() + "/wake.db")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	eng := run.NewEngine(s)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.RunMonitor(ctx, "wake")
	h := api.NewRouter(eng)
	time.Sleep(300 * time.Millisecond) // let the monitor finish its first (empty) pass and go to sleep

	body := `{"name":"wake","class":"wake","tasks":[{"key":"call","executor":"HTTP","timeoutMinutes":1,"payload":{"url":"` + upstream.URL + `"}}]}`
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/workflow", strings.NewReader(body)))
	var created map[string]any
	json.Unmarshal(w.Body.Bytes(), &created)
	id, _ := created["id"].(string)
	if id == "" {
		t.Fatalf("create failed: %d %s", w.Code, w.Body.String())
	}

	var status string
	for i := 0; i < 50 && status != "Succeeded"; i++ { // 5 s, well under the idle backoff
		time.Sleep(100 * time.Millisecond)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/workflow/"+id, nil))
		var got map[string]any
		json.Unmarshal(w.Body.Bytes(), &got)
		status, _ = got["status"].(string)
	}
	if status != "Succeeded" {
		t.Fatalf("workflow still %q after 5s; the monitor was not woken", status)
	}
}
