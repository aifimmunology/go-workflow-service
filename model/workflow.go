package model

import "github.com/google/uuid"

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
	Data      DataMap           `json:"-" bson:"-" yaml:"data" gorm:"-"`
	Tasks     []Task            `json:"-" bson:"-" yaml:"tasks" gorm:"-"`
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
