package mongo_test

import (
	"context"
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
	id := uuid.NewString()
	if w := do("POST", "/task", `{"id":"`+id+`","key":"k","dependsOn":["a"],"workflowId":"`+uuid.NewString()+`"}`); w.Code != http.StatusCreated {
		t.Fatalf("create %d %s", w.Code, w.Body)
	}
	if w := do("GET", "/task/"+id, ""); w.Code != 200 || !strings.Contains(w.Body.String(), id) {
		t.Fatalf("get by id %d %s", w.Code, w.Body)
	}
	if w := do("PUT", "/task/"+id, `{"status":"Running"}`); w.Code != 200 {
		t.Fatalf("update %d %s", w.Code, w.Body)
	}
	if w := do("POST", "/task/filter", `{"filter":{"id":"`+id+`","status":"Running"}}`); !strings.Contains(w.Body.String(), id) {
		t.Fatalf("filter by id %d %s", w.Code, w.Body)
	}
	if w := do("DELETE", "/task/"+id, ""); w.Code != 204 {
		t.Fatalf("delete %d", w.Code)
	}
}
