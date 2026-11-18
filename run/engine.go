package run

import (
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"
)

// An Engine creates, runs and monitors workflows against one set of stores.
// Everything that touches the database goes through an Engine, so a process can
// run several (each with its own stores and monitors), and tests can have
// their own.
//
// Make one with NewEngine, adjust the exported fields if you need to (before
// any monitor starts), then run monitors with RunMonitor.
type Engine struct {
	// LeaseTTL is how long a monitor's claim on a workflow lasts without being
	// renewed, and LeaseHeartbeat how often a running workflow's lease is
	// renewed. Monitors take their settings from the Engine when created.
	LeaseTTL, LeaseHeartbeat time.Duration
	// PollInterval is how often an idle monitor looks for runnable workflows
	// (it backs off, up to five minutes, while there are none; creating or
	// changing a workflow through the API wakes it).
	PollInterval time.Duration
	// Notifier, if set, is called when a workflow finishes (any final status).
	// Errors are logged and never affect the workflow.
	Notifier func(model.WorkflowCompleteMsg) error

	stores    *store.Stores
	runnersMu sync.RWMutex
	runners   map[model.TaskExecutor]reflect.Type
	sleep     func(time.Duration) // waits out retry backoffs

	monMu    sync.Mutex
	monitors []*Monitor // running monitors; the last one started is the default
}

// NewEngine returns an Engine working on s, with every executor registered
// with the package (the built-in ones, and any that contrib packages
// registered when they were imported).
func NewEngine(s *store.Stores) *Engine {
	e := &Engine{
		LeaseTTL:       60 * time.Second,
		LeaseHeartbeat: 20 * time.Second,
		PollInterval:   10 * time.Second,
		stores:         s,
		runners:        map[model.TaskExecutor]reflect.Type{},
		sleep:          time.Sleep,
	}
	registryMu.Lock()
	for k, v := range defaultRunners {
		e.runners[k] = v
	}
	registryMu.Unlock()
	return e
}

// Stores returns the stores the engine works on.
func (e *Engine) Stores() *store.Stores { return e.stores }

// RegisterTaskRunner makes an executor available to this engine only. (The
// package-level RegisterTaskRunner makes one available to every engine made
// afterwards, which is what a contrib package does from its init.)
func (e *Engine) RegisterTaskRunner(exec model.TaskExecutor, runner TaskRunner) error {
	t, err := runnerType(runner)
	if err != nil {
		return err
	}
	e.runnersMu.Lock()
	e.runners[exec] = t
	e.runnersMu.Unlock()
	return nil
}

func runnerType(runner TaskRunner) (reflect.Type, error) {
	if reflect.TypeOf(runner).Kind() != reflect.Ptr {
		return nil, fmt.Errorf("task runner %T must be a pointer type", runner)
	}
	return reflect.TypeOf(runner), nil
}
