// Package api serves the workflow CRUD REST API using go-interlocutor.
//
// SECURITY: every route skips authentication and authorization
// (AllowAnonymous / SkipAuthorize). The service was designed to sit behind
// an authenticating proxy (e.g. Google IAP, oauth2-proxy, a service mesh).
// Before deploying it anywhere reachable by people or systems you don't
// fully trust, put authentication in front of it, or replace the two calls
// in resource() with Authenticate / Authorize implementations.
package api

import (
	"embed"
	"html/template"
	"net/http"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"
)

// Paths of the CRUD resources, relative to the router root.
const (
	WorkflowPath = "workflow"
	TaskPath     = "task"
	DataPath     = "data"
)

//go:embed templates/*.html
var templateFS embed.FS

var templates = template.Must(template.ParseFS(templateFS, "templates/*.html"))

func resource[T any](path string, s interlocutor.Store[T]) *interlocutor.Resource[T] {
	return interlocutor.NewResource(path, s).
		AllowAnonymous(). // authentication is expected to happen upstream
		SkipAuthorize()   // see the package comment
}

// NewRouter returns the CRUD router plus the diagram UI.
func NewRouter(s *store.Stores) *interlocutor.Router {
	rt := interlocutor.NewRouter(interlocutor.WithAPIInfo("go-workflow-service", "0.1.0"))
	rt.Mount(resource[model.Workflow](WorkflowPath, s.Workflows).
		Handle("GET /{id}/full", workflowFull).
		Handle("GET /{id}/events", workflowEvents))
	rt.Mount(resource[model.Task](TaskPath, s.Tasks).
		Handle("GET /{id}/logs", taskLogs))
	rt.Mount(resource[model.Data](DataPath, s.Data))
	rt.HandleFunc("GET /ui/{$}", page("workflow.html", nil))
	rt.HandleFunc("GET /ui/flow/{id}", func(w http.ResponseWriter, r *http.Request) {
		page("flowchart.html", map[string]any{"WorkflowId": r.PathValue("id")})(w, r)
	})
	return rt
}

func page(name string, data any) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := templates.ExecuteTemplate(w, name, data); err != nil {
			http.Error(w, "template error", http.StatusInternalServerError)
		}
	}
}
