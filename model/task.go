package model

import (
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/google/uuid"
)

type Task struct {
	Id                 uuid.UUID         `json:"id" bson:"_id" yaml:"id" gorm:"primaryKey;type:text" interlocutor:"id"`
	WorkflowId         uuid.UUID         `json:"workflowId" bson:"workflowId" yaml:"workflowId" gorm:"index;type:text"`
	OutputDataId       uuid.UUID         `json:"outputDataId" bson:"outputDataId" yaml:"outputDataId" gorm:"type:text"`
	AuditInfo          Audit             `json:"auditInfo" bson:"auditInfo" yaml:"auditInfo" gorm:"serializer:json"`
	Key                string            `json:"key" bson:"key" yaml:"key"`
	Executor           TaskExecutor      `json:"executor" bson:"executor" yaml:"executor"`
	Status             Status            `json:"status" bson:"status" yaml:"status" gorm:"index"`
	Payload            any               `json:"payload" bson:"payload" yaml:"payload" gorm:"serializer:json"`
	AlwaysRun          bool              `json:"alwaysRun" bson:"alwaysRun" yaml:"alwaysRun"`
	CanFail            bool              `json:"canFail" bson:"canFail" yaml:"canFail"`
	DependsOn          []string          `json:"dependsOn" bson:"dependsOn" yaml:"dependsOn" gorm:"serializer:json"`
	StartTime          time.Time         `json:"startTime" bson:"startTime" yaml:"startTime"`
	EndTime            time.Time         `json:"endTime" bson:"endTime" yaml:"endTime"`
	ExpectedRunMinutes int               `json:"expectedRunMinutes" bson:"expectedRunMinutes" yaml:"expectedRunMinutes"`
	TimeoutMinutes     int               `json:"timeoutMinutes" bson:"timeoutMinutes" yaml:"timeoutMinutes"`
	Messages           []WorkflowMessage `json:"messages" bson:"messages" yaml:"messages" gorm:"serializer:json"`
	Tags               map[string]string `json:"tags" bson:"tags" yaml:"tags" gorm:"serializer:json"`
	// Retry overrides the runner's default retry behaviour; see RetryPolicy.
	Retry *RetryPolicy `json:"retry,omitempty" bson:"retry,omitempty" yaml:"retry,omitempty" gorm:"serializer:json"`
	// Attempt counts the tries made so far. It is the engine's, and is reset
	// when the workflow is resumed or reset.
	Attempt int `json:"attempt" bson:"attempt" yaml:"-"`
	// Data is accepted when a workflow is submitted to the run engine and is
	// stored separately as a Data record; it is never persisted on the task.
	Data DataMap `json:"data,omitempty" bson:"-" yaml:"data" gorm:"-"`
}

type TaskLogs struct {
	Id        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	AuditInfo Audit     `json:"auditInfo"`
	Logs      []string  `json:"logs"`
}

func (t *Task) GetId() string { return t.Id.String() }

func (t *Task) SetId(id string) error {
	u, e := uuid.Parse(id)
	if e != nil {
		return e
	}
	t.Id = u
	return nil
}

func (t *Task) SetPayload(p any) { t.Payload = p }

// ValidateCreate is called by interlocutor on POST.
func (t *Task) ValidateCreate() error {
	if t.Key == "" {
		return interlocutor.ValidationFailed("task unique key was not set")
	}
	if t.Retry != nil {
		if e := t.Retry.Validate(); e != nil {
			return e
		}
	}
	t.Attempt = 0
	switch {
	case t.Status == "":
		t.Status = StatusReady
	case !t.Status.IsValid():
		return interlocutor.ValidationFailed("unknown task status %q", t.Status)
	case t.Status != StatusReady:
		return interlocutor.ValidationFailed("a new task's status must be %q, not %q", StatusReady, t.Status)
	}
	return nil
}
