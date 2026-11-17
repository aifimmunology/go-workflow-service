// Package store assembles the three interlocutor stores (workflows, tasks,
// data) from a database backend. The backend is the only thing that varies:
// SQLite by default, or any other GORM dialect via OpenGORM. For a
// non-SQL database (e.g. go-interlocutor/store/mongostore), fill in Stores
// yourself.
package store

import (
	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-interlocutor/store/sqlstore"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Stores is everything the service persists. Implement it with your own
// interlocutor.Store implementations to use another database.
type Stores struct {
	Workflows interlocutor.Store[model.Workflow]
	Tasks     interlocutor.Store[model.Task]
	Data      interlocutor.Store[model.Data]
	// Close releases the underlying connection. May be nil.
	Close func() error
}

// OpenSQLite opens (creating if needed) a SQLite database at path and
// migrates the schema. Use ":memory:" for tests.
func OpenSQLite(path string) (*Stores, error) {
	dsn := path
	if path == ":memory:" {
		// one shared in-memory database for every pooled connection
		dsn = "file::memory:?cache=shared"
	}
	db, err := gorm.Open(sqlite.Open(dsn), gormConfig())
	if err != nil {
		return nil, err
	}
	// SQLite allows one writer; the engine writes from many goroutines.
	// A single pooled connection serializes them instead of failing with
	// "database is locked".
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(1)
	if err := db.Exec("PRAGMA journal_mode=WAL").Error; err != nil {
		return nil, err
	}
	if err := db.Exec("PRAGMA busy_timeout=5000").Error; err != nil {
		return nil, err
	}
	return FromGORM(db)
}

func gormConfig() *gorm.Config {
	return &gorm.Config{Logger: logger.Default.LogMode(logger.Warn)}
}

// OpenGORM builds Stores on any GORM dialector (sqlite, postgres, mysql, ...)
// and migrates the schema. Example:
//
//	store.OpenGORM(postgres.Open("host=... dbname=workflow"))
func OpenGORM(d gorm.Dialector) (*Stores, error) {
	db, err := gorm.Open(d, gormConfig())
	if err != nil {
		return nil, err
	}
	return FromGORM(db)
}

// FromGORM builds Stores on an already-open database and migrates the schema.
func FromGORM(db *gorm.DB) (*Stores, error) {
	w := sqlstore.New[model.Workflow](db)
	t := sqlstore.New[model.Task](db)
	d2 := sqlstore.New[model.Data](db)
	for _, m := range []func() error{w.Migrate, t.Migrate, d2.Migrate} {
		if err := m(); err != nil {
			return nil, err
		}
	}
	return &Stores{
		Workflows: w, Tasks: t, Data: d2,
		Close: func() error {
			sql, err := db.DB()
			if err != nil {
				return err
			}
			return sql.Close()
		},
	}, nil
}
