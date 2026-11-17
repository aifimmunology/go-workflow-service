package api

import (
	"encoding/json"
	"fmt"
	"github.com/aifimmunology/go-interlocutor"
	"net/http"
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
func taskLogs(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
		return
	}
	task, err := run.GetTask(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	resp := model.TaskLogs{
		Id: task.Id, Name: task.Key, Status: string(task.Status), AuditInfo: task.AuditInfo,
		Logs: []string{}}
	if runner, te := run.NewWorkflowTask(task).Runner(); te != nil {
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
func workflowFull(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
		return
	}
	wf, err := run.GetWorkflow(id)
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
func workflowEvents(w http.ResponseWriter, r *http.Request) {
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
		wf, err := run.GetWorkflow(id)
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

// workflowRestart returns the handler for POST /workflow/{id}/resume and
// /reset.
func workflowRestart(op func(uuid.UUID) (*model.Workflow, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := pathID(r)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "id is not a valid UUID")
			return
		}
		wf, err := op(id)
		if err != nil {
			code := http.StatusInternalServerError
			switch interlocutor.KindOf(err) {
			case interlocutor.KindNotFound:
				code = http.StatusNotFound
			case interlocutor.KindConflict:
				code = http.StatusConflict
			case interlocutor.KindBadRequest:
				code = http.StatusBadRequest
			}
			writeErr(w, code, err.Error())
			return
		}
		hideInternals(r, wf)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(wf)
	}
}
