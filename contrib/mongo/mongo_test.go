package mongo_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aifimmunology/go-workflow-service/api"
	wmongo "github.com/aifimmunology/go-workflow-service/contrib/mongo"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/google/uuid"
	"os"
)

// Needs a Mongo server: WORKFLOW_TEST_MONGO_URI=mongodb://localhost:27017
func TestUUIDRoundTrip(t *testing.T) {
	uri := os.Getenv("WORKFLOW_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("WORKFLOW_TEST_MONGO_URI not set")
	}
	db := "wf_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
	s, err := wmongo.Open(context.Background(), uri, db)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := api.NewRouter(run.NewEngine(s))
	do := func(m, p, b string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(m, p, strings.NewReader(b)))
		return w
	}
	// tasks are created with their workflow, and are read-only afterwards
	var wf struct {
		Id      string   `json:"id"`
		TaskIds []string `json:"taskIds"`
	}
	w := do("POST", "/workflow", `{"name":"w","tasks":[{"key":"k","executor":"HTTP","dependsOn":["a"]},{"key":"a","executor":"HTTP"}]}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create %d %s", w.Code, w.Body)
	}
	json.Unmarshal(w.Body.Bytes(), &wf)
	if len(wf.TaskIds) != 2 {
		t.Fatalf("workflow has %d tasks: %s", len(wf.TaskIds), w.Body)
	}
	id := wf.TaskIds[0]
	if w := do("GET", "/task/"+id, ""); w.Code != 200 || !strings.Contains(w.Body.String(), id) {
		t.Fatalf("get by id %d %s", w.Code, w.Body)
	}
	if w := do("POST", "/task/filter", `{"filter":{"id":"`+id+`","status":"Ready"}}`); !strings.Contains(w.Body.String(), id) {
		t.Fatalf("filter by id %d %s", w.Code, w.Body)
	}
	if w := do("PUT", "/task/"+id, `{"status":"Running"}`); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("a task update should not be served: %d", w.Code)
	}
	// the control operations use conditional updates on the store
	for _, c := range []struct{ op, status string }{{"pause", "Paused"}, {"resume", "Ready"}, {"cancel", "Canceled"}} {
		w := do("POST", "/workflow/"+wf.Id+"/"+c.op, "")
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"status":"`+c.status+`"`) {
			t.Fatalf("%s: %d %s", c.op, w.Code, w.Body)
		}
	}
}
