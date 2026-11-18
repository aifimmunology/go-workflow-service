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
	"github.com/aifimmunology/go-workflow-service/run"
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

// api holds what the handlers share.
type api struct{ eng *run.Engine }

// NewRouter returns the router plus the diagram UI, serving the engine's stores
// and using the engine to create, read and control workflows.
//
// The API is deliberately small. Workflows can be created and read (and
// controlled with pause, cancel, resume and reset); tasks and data can only be
// read. Everything else (update, delete, creating a task or data on its own) is
// not served: such a request gets 405 Method Not Allowed, because the engine
// is the only thing that changes these records.
func NewRouter(e *run.Engine) *interlocutor.Router {
	s := e.Stores()
	a := &api{eng: e}
	rt := interlocutor.NewRouter(interlocutor.WithAPIInfo("go-workflow-service", "0.1.0"))
	rt.Mount(resource[model.Workflow](WorkflowPath, workflowStore{s.Workflows, e}).
		Forbid(interlocutor.OpUpdate, interlocutor.OpDelete).
		Postprocess(hideInternals).
		Handle("GET /{id}/full", a.workflowFull).
		Handle("GET /{id}/events", a.workflowEvents).
		Handle("POST /submit", a.workflowSubmit).
		Handle("POST /{id}/pause", a.workflowControl(e.PauseWorkflow)).
		Handle("POST /{id}/cancel", a.workflowControl(e.CancelWorkflow)).
		Handle("POST /{id}/resume", a.workflowControl(e.ResumeWorkflow)).
		Handle("POST /{id}/reset", a.workflowControl(e.ResetWorkflow)))
	rt.Mount(resource[model.Task](TaskPath, s.Tasks).
		Forbid(interlocutor.OpCreate, interlocutor.OpUpdate, interlocutor.OpDelete).
		Handle("GET /{id}/logs", a.taskLogs))
	rt.Mount(resource[model.Data](DataPath, s.Data).
		Forbid(interlocutor.OpCreate, interlocutor.OpUpdate, interlocutor.OpDelete))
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

// hideInternals removes engine-owned fields from every workflow the API returns.
func hideInternals(_ *http.Request, w *model.Workflow) error {
	w.ClaimedBy, w.LeaseUntil = "", nil
	w.Tasks, w.Data = nil, nil
	return nil
}
