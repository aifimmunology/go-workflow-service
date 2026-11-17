package run

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
)

const (
	taskMonitor taskMode = "monitor"
	taskRun     taskMode = "run"
)

// Monitor finds runnable workflows, claims them with a lease and runs them.
// Any number of monitors (in one process or many) may share a database;
// leases make sure each workflow is run by one of them at a time.
type Monitor struct {
	ID    string // identifies this monitor in leases, logs and messages
	Class string // only run workflows of this class; "" = all

	LeaseTTL  time.Duration
	Heartbeat time.Duration

	cache    map[string]struct{}
	cacheMu  sync.Mutex
	finished chan Workflow
	wake     chan struct{} // nudges the poll loop to look now
}

// NewMonitor creates a monitor; call Run to start it.
func NewMonitor(class string) *Monitor {
	return &Monitor{
		ID:        fmt.Sprintf("%s-%s", class, uuid.NewString()[:8]),
		Class:     class,
		LeaseTTL:  LeaseTTL,
		Heartbeat: LeaseHeartbeat,
		cache:     map[string]struct{}{},
		finished:  make(chan Workflow),
		wake:      make(chan struct{}, 1),
	}
}

// Wake makes the monitor look for runnable workflows now and resets its idle
// backoff, instead of waiting out the current poll delay. It never blocks.
func (m *Monitor) Wake() {
	select {
	case m.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// WakeMonitors wakes the default monitor, if this process runs one. Call it
// after creating or changing a workflow so it is picked up promptly.
func WakeMonitors() {
	if m := theDefaultMonitor(); m != nil {
		m.Wake()
	}
}

// defaultMonitor is the monitor SubmitWorkflow hands new workflows to, set by
// MonitorWorkflows.
var (
	defaultMonitor   *Monitor
	defaultMonitorMu sync.Mutex
)

func theDefaultMonitor() *Monitor {
	defaultMonitorMu.Lock()
	defer defaultMonitorMu.Unlock()
	return defaultMonitor
}

var pollInterval = time.Duration(10) * time.Second

type taskDone struct {
	key     string
	e       error
	canFail bool
}

type taskMode string

// MonitorWorkflows runs a monitor for class ("" = all classes) and registers
// it as the default monitor. It never returns.
func MonitorWorkflows(class string) {
	m := NewMonitor(class)
	defaultMonitorMu.Lock()
	defaultMonitor = m
	defaultMonitorMu.Unlock()
	m.Run()
}

// Run polls for runnable workflows forever.
func (m *Monitor) Run() {
	class := m.Class
	log.Main.Info("Workflow monitor starting",
		log.D{"class": class, "identifier": m.ID})

	max := time.Duration(5) * time.Minute
	backoff := pollInterval
	chirp := time.NewTicker(5 * time.Minute)
	start := time.Now()
	go m.workflowFinishedMonitor()

	for {
		select {
		case <-chirp.C:
			log.Main.Info("Workflow monitor heartbeat",
				log.D{
					"monitorId": m.ID,
					"uptime":    fmt.Sprintf("%.2f", time.Since(start).Seconds())})
		default:
			//do not chirp right now
		}

		if workflows, e := getAvailableWorkflows(class); e != nil {
			log.Main.Error("Failed to load workflows",
				log.D{"error": e.Error()})
			if backoff < max {
				backoff *= 2
			}
		} else {
			launched := 0
			for idx := range workflows {
				backoff = pollInterval
				if m.hasCache(workflows[idx].Id.String()) {
					continue //already running here
				}
				if m.launch(&workflows[idx]) {
					launched += 1
				}
			}
			if launched == 0 {
				if backoff < max {
					backoff *= 2
				}
			}
		}
		select {
		case <-time.After(backoff):
		case <-m.wake:
			backoff = pollInterval
		}
	}
}

// launch claims a workflow and, if the claim succeeds, starts running it.
// It reports whether this monitor took the workflow.
func (m *Monitor) launch(w *model.Workflow) bool {
	if ok, err := claim(w.Id, m.ID, m.LeaseTTL); err != nil {
		log.Main.Error("could not claim workflow", log.D{"workflow": w.Id, "error": err.Error()})
		return false
	} else if !ok {
		return false //another monitor has it
	}
	// we hold the lease now; look at the workflow as it is now, not as it was polled
	loaded, err := loadWorkflow(w.Id)
	runw := m.newWorkflow(loaded)
	if err != nil || (loaded.Status != model.StatusReady && loaded.Status != model.StatusRunning &&
		loaded.Status != model.StatusSoftFailed) {
		release(w.Id, m.ID)
		return false
	}
	runw.owner = m.ID
	if loaded.Status == model.StatusSoftFailed && loaded.NoRetries {
		log.Main.Info("Workflow set for no retries, hard-failing",
			log.D{"name": loaded.Name, "id": loaded.Id.String()})
		hardFailWorkflow(runw, fmt.Errorf("no retries flag was set"))
		release(w.Id, m.ID)
		return true
	}
	m.writeCache(loaded.Id.String())
	log.Main.Info("Workflow monitor initiating run of workflow",
		log.D{"monitor": m.ID, "workflow": loaded.Name, "id": loaded.Id, "status": loaded.Status})
	go m.runWorkflow(runw)
	return true
}

func SubmitWorkflow(wkfl *model.Workflow) error {
	if e := SaveWorkflow(wkfl); e != nil {
		return e
	} else if wkfl.Id == uuid.Nil {
		//uh wut
		//CODE IS SO BAD
		return fmt.Errorf("submitted workflow but its id was nil")
	}
	if m := theDefaultMonitor(); m != nil {
		if wkfl.Status == model.StatusReady {
			log.Main.Info("Workflow in ready status, submitting for run",
				log.D{"name": wkfl.Name, "id": wkfl.Id.String()})
			m.launch(wkfl)
		} else {
			log.Main.Info("Workflow not in ready status, not running",
				log.D{"name": wkfl.Name, "status": wkfl.Status, "id": wkfl.Id.String()})
		}
	} else {
		log.Main.Warning("No workflow monitor is running. Workflow has been saved, but will not run until a monitor starts",
			log.D{"workflow": wkfl.Id, "class": wkfl.Class})
	}
	return nil
}

func (m *Monitor) deleteCache(id string) {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	delete(m.cache, id)
}

func (m *Monitor) doRunTask(
	mode taskMode,
	task WorkflowTask,
	workflow Workflow,
	waits map[string]chan taskDone,
	sends []chan taskDone,
	allDone chan taskDone) {

	log.Main.Info("Starting task run by waiting for dependencies",
		log.D{
			"mode":     mode,
			"monitor":  m.ID,
			"task":     task.Key(),
			"workflow": workflow.GetId(),
			"status":   task.GetStatus(),
			"waits":    len(waits)})
	var dependencyError error
	for wait, c := range waits {
		resp := <-c
		if resp.e != nil {
			dependencyError = resp.e
			log.Main.Debug("Waiting task received notification that dependency failed",
				log.D{
					"task":       task.Key(),
					"workflow":   workflow.GetId(),
					"dependency": wait,
					"error":      resp.e.Error()})
		}
	}
	log.Main.Info("All task dependencies completed, examining task status",
		log.D{"mode": mode,
			"monitorId": m.ID,
			"task":      task.Key(),
			"workflow":  workflow.GetId(),
			"status":    task.GetStatus()})

	finalStatus := fmt.Errorf("final status was not set")
	doSendNotification := true
	defer func() {
		if !doSendNotification {
			log.Main.Info("Not sending task completion notification due to task status",
				log.D{
					"task":     task.Key(),
					"workflow": workflow.GetId(),
					"status":   task.GetStatus()})
			return
		}
		for _, c := range sends {
			c <- taskDone{key: task.Key(), canFail: task.CanFail(), e: finalStatus}
		}
		allDone <- taskDone{key: task.Key(), canFail: task.CanFail(), e: finalStatus}
	}()

	//Has the workflow been cancelled/paused/whatever?
	//reload it so we have the latest status
	workflow.Reload()
	if l, ok := workflow.(interface{ Lost() bool }); ok && l.Lost() {
		//someone else owns this workflow now; touch nothing
		finalStatus = fmt.Errorf("workflow lease lost")
		return
	}
	if workflow.GetStatus() != model.StatusRunning {
		log.Main.Info("Workflow is no longer running, not running any further tasks",
			log.D{
				"workflow":    workflow.GetId(),
				"currentTask": task.Key(),
				"status":      workflow.GetStatus()})
		skipTask(task, fmt.Errorf("Workflow in status %s", workflow.GetStatus()))
		return
	}

	//did things upstream fill in any template variables that we need to run this task?
	if e := updateTemplateVars(workflow, task.Key()); e != nil {
		//dangit.
		log.Main.Error("Failed to update template variables for task. Cannot run",
			log.D{
				"mode":     mode,
				"workflow": workflow.GetId(),
				"task":     task.Key(),
				"taskId":   task.GetId(),
				"error":    e.Error()})
		hardFailTask(task, e)
		finalStatus = e
		return
	} else {
		//update the task in the workflow with the new template variable values
		if ut, te := workflow.GetTask(task.Key()); te != nil {
			log.Main.Error("Failed to reload task with updated template variables. Cannot run",
				log.D{
					"mode":     mode,
					"workflow": workflow.GetId(),
					"task":     task.Key(),
					"taskId":   task.GetId(),
					"error":    te.Error()})
			hardFailTask(task, te)
			finalStatus = te
			return
		} else {
			task = ut
		}
	}
	isRetry := false
	//did it somehow finish while we were waiting?
	if taskIsFinished(task) {
		log.Main.Info("Task has been run already",
			log.D{
				"monitorId": m.ID,
				"task":      task.Key(),
				"workflow":  workflow.GetId(),
				"status":    task.GetStatus()})
		if taskCanRetry(task) {
			log.Main.Info("Task in re-runnable status. Will re-run task",
				log.D{
					"monitorId": m.ID,
					"task":      task.Key(),
					"workflow":  workflow.GetId(),
					"status":    task.GetStatus()})
			isRetry = true
		} else {
			//otherwise there's nothing for us to do here
			if task.GetStatus() != model.StatusSucceeded {
				finalStatus = fmt.Errorf("task finished with status %s", task.GetStatus())
			} else {
				log.Main.Info("Task's final status was success",
					log.D{
						"monitorId": m.ID,
						"task":      task.Key(),
						"workflow":  workflow.GetId(),
						"status":    task.GetStatus()})
				finalStatus = nil
			}
			return
		}
	}

	if mode == taskRun {
		//are we even going to run this task?
		if dependencyError != nil {
			if task.AlwaysRun() {
				log.Main.Info("Task marked to always run, ignoring dependency failure",
					log.D{
						"mode":          mode,
						"error":         dependencyError.Error(),
						"workflow":      workflow.WorkflowName(),
						"task":          task.Key(),
						"currentStatus": task.GetStatus()})
			} else {
				log.Main.Info("Task dependency failed, skipping task",
					log.D{
						"mode":          mode,
						"error":         dependencyError.Error(),
						"workflow":      workflow.WorkflowName(),
						"task":          task.Key(),
						"currentStatus": task.GetStatus()})
				skipTask(task, dependencyError)
				finalStatus = fmt.Errorf("task %s skipped due to dependency failure: %s",
					task.Key(),
					dependencyError)
				return
			}
		}
	}

	//we made it!
	//time to (try to) run or monitor this task
	if r, e := task.Runner(); e != nil {
		//if a task does not have a valid runner,
		//it will never succeed and this workflow will always fail
		log.Main.Info("Task does not have a valid task runner. Cannot run",
			log.D{
				"mode":     mode,
				"workflow": workflow.GetId(),
				"task":     task.Key(),
				"error":    e.Error()})
		hardFailTask(task, e)
		finalStatus = e
		return
	} else {
		log.Main.Info("Starting workflow task run/monitor",
			log.D{
				"monitorId": m.ID,
				"mode":      mode,
				"workflow":  workflow.WorkflowName(),
				"task":      task.Key(),
				"runner":    r.Name()})
		var execError error
		if mode == taskRun {
			markTaskRunning(task)
			execError = r.Run(workflow)
		} else {
			execError = r.Monitor(workflow)
		}
		if execError != nil {
			log.Main.Info("Workflow task failed",
				log.D{
					"mode":     mode,
					"workflow": workflow.GetId(),
					"task":     task.Key(),
					"error":    execError.Error()})
			if isRetry || !r.CanRetry() {
				//Well son, you tried and you failed.
				//You've learned an important lesson: never try
				log.Main.Info("Task failed and cannot be retried. Marking as hard failure",
					log.D{
						"mode":           mode,
						"wasRetry":       isRetry,
						"runner":         r.Name(),
						"runnerCanRetry": r.CanRetry(),
						"workflow":       workflow.GetId(),
						"task":           task.Key(),
						"error":          execError.Error()})
				hardFailTask(task, execError)
			} else {
				//we can retry this task. So we:
				// - mark the soft failure
				// - log the error and the fact that we're retrying
				// - suspend the alerting of downstream tasks
				// - hope that the retry goes better than this one did
				// - if it doesn't, well, then we hard fail it and move on with our lives
				softFailTask(task, execError)
				log.Main.Info("Task failed but can be retried. Marking as soft failure",
					log.D{
						"mode":     mode,
						"workflow": workflow.GetId(),
						"task":     task.Key(),
						"error":    execError.Error()})
				doSendNotification = false
				m.doRunTask(mode, task, workflow, nil, sends, allDone)
				return
			}
			finalStatus = execError
		} else {
			succeedTask(task,
				fmt.Sprintf("Task %s with runner %s was successful",
					task.Key(),
					r.Name()))
			log.Main.Info("Workflow task successful",
				log.D{
					"mode":                   mode,
					"workflow":               workflow.GetId(),
					"task":                   task.Key(),
					"taskId":                 task.GetId(),
					"runtimeDurationSeconds": int(task.EndTime().Sub(task.StartTime()).Seconds()),
				})
			finalStatus = nil
		}
	}
}

func (m *Monitor) hasCache(id string) bool {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	_, has := m.cache[id]
	return has
}

// Notifier is called when a workflow finishes (any final status).
// Set it before MonitorWorkflows; nil disables notification.
// Errors are logged and never affect the workflow.
var Notifier func(model.WorkflowCompleteMsg) error

func notifyWorkflowComplete(workflow Workflow) {
	if Notifier == nil {
		return
	}
	wfGuid, err := uuid.Parse(workflow.GetId())
	if err != nil {
		log.Main.Error(fmt.Sprintf("cannot notify completion of workflow %s: %s", workflow.GetId(), err))
		return
	}
	msg := model.WorkflowCompleteMsg{
		WorkflowId: wfGuid,
		Status:     workflow.GetStatus().String(),
		Action:     model.WorkflowCompleteMsgAction}
	if err := Notifier(msg); err != nil {
		log.Main.Error("completion notifier failed", log.D{"workflow": workflow.GetId(), "error": err.Error()})
	}
}

func (m *Monitor) runWorkflow(workflow Workflow) {
	defer func() {
		m.finished <- workflow
	}()
	if impl, ok := workflow.(*wkflImpl); ok && impl.owner == m.ID {
		defer m.holdLease(impl)()
	}

	//start by seeing what state we've arrived in
	isRetry := false
	if workflow.Finished() {
		log.Main.Error("Received request to run workflow in non-runnable condition.",
			log.D{
				"workflow": workflow.WorkflowName(),
				"status":   workflow.GetStatus()})
		return
	} else if workflow.GetStatus() == model.StatusSoftFailed {
		if e := resetWorkflowTasks(workflow); e != nil {
			//CODE IS SUPER BAD THIS SHOULD NEVER HAPPEN
			log.Main.Error("Couldn't reset tasks for workflow retry",
				log.D{
					"workflow": workflow.WorkflowName(),
					"status":   workflow.GetStatus(),
					"error":    e.Error()})
			hardFailWorkflow(workflow, e)
			return
		}
		isRetry = true
	}
	log.Main.Info("Beginning run of workflow",
		log.D{
			"status":  workflow.GetStatus(),
			"name":    workflow.WorkflowName(),
			"isRetry": isRetry})
	startWorkflow(workflow)
	tasks, te := workflow.WorkflowTasks()
	if te != nil {
		//a workflow with bad tasks will never succeed
		e := fmt.Errorf("workflow %s failed. %s", workflow.WorkflowName(), te.Error())
		log.Main.Info("Workflow tasks failed to order, can't run",
			log.D{"name": workflow.WorkflowName(), "error": e, "isRetry": isRetry})
		hardFailWorkflow(workflow, e)
		return
	}
	runMap := map[string][]chan taskDone{}
	//do a first pass to build the map and see what depends upon what
	for _, task := range tasks {
		if _, seen := runMap[task.Key()]; seen {
			//CODE IS BAD WHAT HAS HAPPENED OH MY GOD WHAT
			e := fmt.Errorf("saw repeated task %s in workflow %s",
				task.Key(),
				workflow.WorkflowName())
			log.Main.Error(e)
			hardFailWorkflow(workflow, e)
			return
		} else {
			runMap[task.Key()] = nil
		}
		for _, dep := range task.DependsOn() {
			if chans, has := runMap[dep]; !has {
				//this task has a dependency that we haven't yet seen.
				//This means the tasks were incorrectly ordered
				//And that our graph is badly constructed. As such this is a
				//CODE IS BAD FIX CODE
				//moment
				e := fmt.Errorf(
					"task %s dependecy %s has not yet been seen. Workflow %s tasks are not correctly ordered. Workflow failed",
					task.Key(),
					dep,
					workflow.WorkflowName(),
				)
				hardFailTask(task, e)
				hardFailWorkflow(workflow, e)
				return
			} else {
				//add a channel to the dependencies for this task
				runMap[dep] = append(chans, make(chan taskDone))
			}
		}
	}
	//make channels to send back to the workflow
	reportBack := map[string]chan taskDone{}
	log.Main.Debug("Examining workflow tasks",
		log.D{"count": len(tasks), "flow": workflow.GetId()})
	for i, _ := range tasks {
		reportBackChan := make(chan taskDone)
		sendchans := runMap[tasks[i].Key()]
		waitchans := map[string]chan taskDone{}
		for _, dep := range tasks[i].DependsOn() {
			//if I have done my job correctly,
			//there is exactly one channel per task dependent on it
			//in the run map...
			waits := runMap[dep]
			if len(waits) == 0 {
				//I HAVE NOT DONE MY JOB CORRECTLY
				e := fmt.Errorf("expected a wait channel for task %s, upon which %s depends",
					dep,
					tasks[i].Key())
				hardFailTask(tasks[i], e)
				hardFailWorkflow(workflow, e)
				return
			}
			//...ahem...so when we start the task that depends upon it
			//we pull off the first channel, send it to the task runner
			//and then put it on the back of the list
			//So we should have the same number of wait-ers and send-ers
			//And the wait-ers are all waiting on different channels from the send-ers
			c, therest := waits[0], waits[1:]
			waitchans[dep] = c
			runMap[dep] = append(therest, c)
		}
		log.Main.Debug("Examining workflow task",
			log.D{
				"workflow": workflow.GetId(),
				"task":     tasks[i].Key(),
				"status":   tasks[i].GetStatus()})
		//Now...is the task already running?
		mode := taskRun
		if taskIsRunning(tasks[i]) {
			log.Main.Debug("Task is running, will monitor",
				log.D{"workflow": workflow.GetId(),
					"task": tasks[i].Key(), "status": tasks[i].GetStatus()})
			mode = taskMonitor
		} else {
			log.Main.Debug("Task needs to be run",
				log.D{"workflow": workflow.GetId(),
					"task": tasks[i].Key(), "status": tasks[i].GetStatus()})
		}
		if isRetry {
			//if we are retrying the whole flow, set the tasks initial status to ready
			//'cuz, like, we're retrying here
			tasks[i].SetStatus(model.StatusReady)
		}
		go m.doRunTask(mode, tasks[i], workflow, waitchans, sendchans, reportBackChan)
		reportBack[tasks[i].Key()] = reportBackChan
	}

	log.Main.Info("All workflow tasks submitted, waiting for task completions",
		log.D{
			"workflow": workflow.WorkflowName(),
			"id":       workflow.GetId(),
			"tasks":    len(tasks)})

	taskMap := map[string]error{}
	for key, c := range reportBack {
		log.Main.Debug("Workflow waiting for notification",
			log.D{"from": key, "workflow": workflow.GetId()})
		resp := <-c
		if resp.canFail && resp.e != nil {
			log.Main.Info("Ignoring task error. Task is allowed to fail.",
				log.D{"task": key, "error": resp.e.Error()})
			taskMap[key] = nil
		} else {
			taskMap[key] = resp.e
		}
		log.Main.Debug("Received task complete notification",
			log.D{
				"workflow": workflow.WorkflowName(),
				"id":       workflow.GetId(),
				"sender":   resp.key,
				"task":     key})
	}

	log.Main.Info("All workflow tasks completed",
		log.D{
			"workflow": workflow.WorkflowName(),
			"id":       workflow.GetId()})

	//final status of workflow is success if everything succeeded,
	//failure if anything failed and this is our first try
	//hard failure if anything failed and this is our second try
	var failures []string
	for task, e := range taskMap {
		if e != nil {
			failures = append(failures, task)
		}
	}
	if len(failures) == 0 {
		log.Main.Info("All workflow tasks completed successfully, marking workflow as successful",
			log.D{
				"workflow": workflow.WorkflowName(),
				"id":       workflow.GetId(),
			})
		succeedWorkflow(workflow)
	} else {
		e := fmt.Errorf("workflow had failed task(s): %s",
			strings.Join(failures, ", "))
		if isRetry || !workflow.CanRetry() {
			log.Main.Info("Cannot retry workflow, marking as hard failure",
				log.D{
					"workflow": workflow.WorkflowName(),
					"id":       workflow.GetId(),
					"error":    e.Error()})
			hardFailWorkflow(workflow, e)
		} else {
			log.Main.Info("Workflow failed, marking workflow soft failure",
				log.D{"workflow": workflow.WorkflowName(), "error": e.Error()})
			softFailWorkflow(workflow, e)
		}
	}
}

func (m *Monitor) workflowFinishedMonitor() {
	chirp := time.NewTicker(5 * time.Minute)
	start := time.Now()
	for {
		select {
		case wf := <-m.finished:
			log.Main.Debug("Received workflow done notification",
				log.D{"workflow": wf.GetId()})

			notifyWorkflowComplete(wf)
			m.deleteCache(wf.GetId())
		case <-chirp.C:
			log.Main.Debug("Workflow finish monitor heartbeat",
				log.D{"uptime": fmt.Sprintf("%.2f", time.Since(start).Seconds())})
		}
	}
}

func (m *Monitor) writeCache(id string) {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	m.cache[id] = struct{}{}
}
