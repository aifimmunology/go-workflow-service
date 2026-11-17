// Package mongo builds the service's Stores on MongoDB. It is a separate
// module so the core service does not depend on the Mongo driver.
package mongo

import (
	"context"

	"github.com/aifimmunology/go-interlocutor/store/mongostore"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Collection names.
const (
	WorkflowCollection = "Workflow"
	TaskCollection     = "Task"
	DataCollection     = "Data"
)

// Open connects to uri and returns Stores over the Workflow, Task and Data
// collections of database dbName.
func Open(ctx context.Context, uri, dbName string) (*store.Stores, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx, nil); err != nil {
		client.Disconnect(ctx)
		return nil, err
	}
	db := client.Database(dbName)
	return &store.Stores{
		Workflows: mongostore.New[model.Workflow](db.Collection(WorkflowCollection)),
		Tasks:     mongostore.New[model.Task](db.Collection(TaskCollection)),
		Data:      mongostore.New[model.Data](db.Collection(DataCollection)),
		Close:     func() error { return client.Disconnect(context.Background()) },
	}, nil
}
