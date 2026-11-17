package model

import (
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/google/uuid"
)

// Submitting: POST a workflow with its Tasks (and, optionally, Data) inline and
// the service creates them first, in dependency order, then the workflow with
// the resulting ids; if anything fails nothing is left behind. The same goes
// for a task submitted with Data. Both are omitted from responses.
//
// A workflow is stored separately from its tasks and data so that each can be
// updated independently while the workflow runs. You may submit a workflow with
// a list of Tasks and a Data map (the `-` fields below); they are not
// persisted on the workflow. The run engine creates the Task and Data records
// and fills in TaskIds and DataId. If you use the CRUD API directly, create
// those records yourself first.
type Workflow struct {
	Id        uuid.UUID         `json:"id" bson:"_id" yaml:"id" gorm:"primaryKey;type:text" interlocutor:"id"`
	DataId    uuid.UUID         `json:"outputDataId" bson:"outputDataId" yaml:"outputDataId" gorm:"type:text"`
	AuditInfo Audit             `json:"auditInfo" bson:"auditInfo" yaml:"auditInfo" gorm:"serializer:json"`
	Name      string            `json:"name" bson:"name" yaml:"name" gorm:"index"`
	Class     string            `json:"class" bson:"class" yaml:"class" gorm:"index"`
	NoRetries bool              `json:"noRetries" bson:"noRetries" yaml:"noRetries"`
	Tags      map[string]string `json:"tags" bson:"tags" yaml:"tags" gorm:"serializer:json"`
	Status    Status            `json:"status" bson:"status" yaml:"status" gorm:"index"`
	Messages  []WorkflowMessage `json:"messages" bson:"messages" yaml:"messages" gorm:"serializer:json"`
	TaskIds   []uuid.UUID       `json:"taskIds" bson:"taskIds" yaml:"taskIds" gorm:"serializer:json"`
	Data      DataMap           `json:"data,omitempty" bson:"-" yaml:"data" gorm:"-"`
	Tasks     []Task            `json:"tasks,omitempty" bson:"-" yaml:"tasks" gorm:"-"`

	// Lease fields belong to the run engine: whichever monitor holds an
	// unexpired lease is the only one allowed to run this workflow. They are
	// stored under real JSON names (the SQL store updates records by merging
	// JSON) but are hidden from the REST API (see api.hideInternals), cannot be
	// written through it, and are never part of a whole-record save
	// (engine:"internal"; see store.PatchOf).
	ClaimedBy  string     `json:"claimedBy,omitempty" bson:"claimedBy" yaml:"-" gorm:"index" validate:"woco" engine:"internal"`
	LeaseUntil *time.Time `json:"leaseUntil,omitempty" bson:"leaseUntil" yaml:"-" gorm:"index" validate:"woco" engine:"internal"`
}

// Epoch is the lease time of a workflow nobody holds: always in the past.
var Epoch = time.Unix(0, 0).UTC()

// ValidateCreate is called by interlocutor on POST, and by the engine when it
// creates a workflow. Workflows start unclaimed, whatever the client sent.
func (w *Workflow) ValidateCreate() error {
	switch w.Status {
	case "":
		w.Status = StatusReady
	case StatusReady, StatusPaused:
	default:
		return interlocutor.ValidationFailed("a new workflow's status must be %q or %q, not %q",
			StatusReady, StatusPaused, w.Status)
	}
	e := Epoch
	w.ClaimedBy, w.LeaseUntil = "", &e
	return nil
}

func (w *Workflow) GetId() string { return w.Id.String() }

func (w *Workflow) SetId(id string) error {
	u, e := uuid.Parse(id)
	if e != nil {
		return e
	}
	w.Id = u
	return nil
}
