package model

import (
	"time"

	"github.com/google/uuid"
)

const (
	WorkflowCompleteMsgAction string = "workflow-complete"
	WorkflowStatusFailed      string = "workflow-failed"
	WorkflowStatusSuccess     string = "workflow-success"
)

type WorkflowMessage struct {
	Message   string    `json:"message"`
	MonitorId string    `json:"monitorId"`
	Timestamp time.Time `json:"timestamp"`
}

// WorkflowCompleteMsg is published when a workflow finishes.
type WorkflowCompleteMsg struct {
	WorkflowId uuid.UUID `json:"workflowId"`
	Status     string    `json:"status"`
	Action     string    `json:"action"`
}
