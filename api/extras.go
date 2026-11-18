package api

import (
	"encoding/json"
	"fmt"
	"github.com/aifimmunology/go-interlocutor"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/google/uuid"
)

// SSEInterval is how often the events endpoint re-reads the workflow.
var SSEInterval = 15 * time.Second

func pathID(r *http.Request) (uuid.UUID, error) {
	return uuid.Parse(r.PathValue("id"))
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"message": msg})
}

// taskLogs: GET /task/{id}/logs
func (a *api) taskLogs(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
		return
	}
	task, err := a.eng.GetTask(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	resp := model.TaskLogs{
		Id: task.Id, Name: task.Key, Status: string(task.Status), AuditInfo: task.AuditInfo,
		Logs: []string{}}
	if runner, te := a.eng.NewWorkflowTask(task).Runner(); te != nil {
		resp.Logs = append(resp.Logs, fmt.Sprintf("Unable to fetch logs. %s", te))
	} else if l, is := runner.(run.Logger); is {
		if logs, le := l.Logs(); le != nil {
			resp.Logs = append(resp.Logs, fmt.Sprintf("Task runner %s unable to retrieve logs. %s", runner.Name(), le))
		} else {
			resp.Logs = logs
		}
	} else {
		for _, m := range task.Messages {
			resp.Logs = append(resp.Logs, fmt.Sprintf("%s: %s", m.Timestamp.Format(time.RFC822), m.Message))
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// workflowFull: GET /workflow/{id}/full, the workflow with its tasks and data inlined.
func (a *api) workflowFull(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
		return
	}
	wf, err := a.eng.GetWorkflow(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	b, err := wf.ToJSONBytes()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

// workflowEvents: GET /workflow/{id}/events, server-sent events until the workflow finishes.
func (a *api) workflowEvents(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	for {
		wf, err := a.eng.GetWorkflow(id)
		if err != nil {
			fmt.Fprintf(w, "event: error\ndata: %q\n\n", err.Error())
			flusher.Flush()
			return
		}
		b, err := wf.ToJSONBytes()
		if err != nil {
			fmt.Fprintf(w, "event: error\ndata: %q\n\n", err.Error())
			flusher.Flush()
			return
		}
		fmt.Fprintf(w, "data: %s\n\n", b)
		flusher.Flush()
		if wf.Finished() {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(SSEInterval):
		}
	}
}

// statusOf maps an engine error to an HTTP status.
func statusOf(err error) int {
	switch interlocutor.KindOf(err) {
	case interlocutor.KindNotFound:
		return http.StatusNotFound
	case interlocutor.KindConflict:
		return http.StatusConflict
	case interlocutor.KindBadRequest, interlocutor.KindValidation:
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

// maxDefinitionBytes bounds a submitted definition.
const maxDefinitionBytes = 1 << 20

// workflowSubmit: POST /workflow/submit takes a workflow definition as YAML (or
// JSON), with ${name} variables filled from `var.name=value` query parameters,
// and creates the workflow exactly as POST /workflow does. With dryRun=true it
// validates the definition and creates nothing, answering with the definition
// as it would be submitted (variables replaced).
func (a *api) workflowSubmit(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxDefinitionBytes))
	if err != nil {
		writeErr(w, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("the definition must be at most %d bytes", maxDefinitionBytes))
		return
	}
	vars := map[string]any{}
	for k, v := range r.URL.Query() {
		if name, ok := strings.CutPrefix(k, "var."); ok && name != "" && len(v) > 0 {
			vars[name] = v[0]
		}
	}
	wf, err := run.ParseWorkflowYAML(body, vars)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Query().Get("dryRun") == "true" {
		resolved, _ := json.Marshal(wf) // as submitted, before the engine rewrites inline children
		if err := a.eng.DryRunWorkflow(wf); err != nil {
			writeErr(w, statusOf(err), err.Error())
			return
		}
		fmt.Fprintf(w, `{"valid":true,"workflow":%s}`, resolved)
		return
	}
	if err := a.eng.CreateWorkflow(wf); err != nil {
		writeErr(w, statusOf(err), err.Error())
		return
	}
	a.eng.WakeMonitors()
	out, err := a.eng.LoadWorkflow(wf.Id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	hideInternals(r, out)
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(out)
}

// workflowControl returns the handler for POST /workflow/{id}/pause, /cancel,
// /resume and /reset: each runs one engine operation and answers with the
// workflow as it is afterwards.
func (a *api) workflowControl(op func(uuid.UUID) (*model.Workflow, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := pathID(r)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
			return
		}
		wf, err := op(id)
		if err != nil {
			writeErr(w, statusOf(err), err.Error())
			return
		}
		hideInternals(r, wf)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(wf)
	}
}
