package run

import (
	"context"
	"fmt"
	"maps"
	"slices"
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

	eng      *Engine
	cache    map[string]struct{}
	cacheMu  sync.Mutex
	finished chan Workflow
	wake     chan struct{} // nudges the poll loop to look now

	done     chan struct{} // closed when the monitor shuts down
	doneOnce sync.Once
	held     map[uuid.UUID]*heldLease // workflows whose lease this monitor is renewing
	heldMu   sync.Mutex
}

// heldLease is a lease a monitor is keeping alive for a running workflow.
type heldLease struct {
	w         *wkflImpl
	stopRenew func()
}

// NewMonitor creates a monitor; call Run to start it.
func (eng *Engine) NewMonitor(class string) *Monitor {
	return &Monitor{
		ID:        fmt.Sprintf("%s-%s", class, uuid.NewString()[:8]),
		Class:     class,
		LeaseTTL:  eng.LeaseTTL,
		Heartbeat: eng.LeaseHeartbeat,
		eng:       eng,
		cache:     map[string]struct{}{},
		finished:  make(chan Workflow),
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		held:      map[uuid.UUID]*heldLease{},
	}
}

// RunMonitor runs a monitor for class ("" = all classes) until ctx is
// cancelled. See Monitor.Run.
func (eng *Engine) RunMonitor(ctx context.Context, class string) {
	eng.NewMonitor(class).Run(ctx)
}

func (eng *Engine) addMonitor(m *Monitor) {
	eng.monMu.Lock()
	defer eng.monMu.Unlock()
	eng.monitors = append(eng.monitors, m)
}

func (eng *Engine) removeMonitor(m *Monitor) {
	eng.monMu.Lock()
	defer eng.monMu.Unlock()
	eng.monitors = slices.DeleteFunc(eng.monitors, func(x *Monitor) bool { return x == m })
}

// defaultMonitor is the monitor SubmitWorkflow hands new workflows to: the
// most recently started one still running.
func (eng *Engine) defaultMonitor() *Monitor {
	eng.monMu.Lock()
	defer eng.monMu.Unlock()
	if len(eng.monitors) == 0 {
		return nil
	}
	return eng.monitors[len(eng.monitors)-1]
}

// Wake makes the monitor look for runnable workflows now and resets its idle
// backoff, instead of waiting out the current poll delay. It never blocks.
func (m *Monitor) Wake() {
	select {
	case m.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// WakeMonitors wakes the engine's running monitors. Call it after creating or
// changing a workflow so it is picked up promptly.
func (eng *Engine) WakeMonitors() {
	eng.monMu.Lock()
	ms := slices.Clone(eng.monitors)
	eng.monMu.Unlock()
	for _, m := range ms {
		m.Wake()
	}
}

type taskDone struct {
	key     string
	e       error
	canFail bool
}

type taskMode string

// Run polls for runnable workflows until ctx is cancelled.
//
// On cancellation the monitor stops taking work and lets go of every lease it
// holds right away, so another monitor can resume those workflows at once
// instead of waiting for the leases to expire. Tasks that were in flight keep
// running until the process exits, but the workflows are abandoned: no further
// tasks are started for them and the engine's writes to them are refused
// (they are fenced on the lease). The next monitor finds them still Running and
// re-monitors their running tasks, so tasks should be idempotent.
func (m *Monitor) Run(ctx context.Context) {
	class := m.Class
	log.Main.Info("Workflow monitor starting",
		log.D{"class": class, "identifier": m.ID})
	m.eng.addMonitor(m)
	defer m.eng.removeMonitor(m)
	defer m.shutdown()

	pollInterval := m.eng.PollInterval
	max := time.Duration(5) * time.Minute
	backoff := pollInterval
	chirp := time.NewTicker(5 * time.Minute)
	defer chirp.Stop()
	start := time.Now()
	go m.workflowFinishedMonitor()

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-chirp.C:
			log.Main.Info("Workflow monitor heartbeat",
				log.D{
					"monitorId": m.ID,
					"uptime":    fmt.Sprintf("%.2f", time.Since(start).Seconds())})
		default:
			//do not chirp right now
		}

		if workflows, e := m.eng.getAvailableWorkflows(class); e != nil {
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
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		case <-m.wake:
			backoff = pollInterval
		}
	}
}

// stoppedByRequest reports whether the workflow has been paused or canceled
// (by the API) since it started.
func stoppedByRequest(w Workflow) bool {
	w.Reload()
	s := w.GetStatus()
	return s == model.StatusPaused || s == model.StatusCanceled
}

// IsCanceled reports whether the workflow has been canceled. A task runner
// that waits for a long time (a poller, a job in a cluster) should check it
// while it waits and give up when it is true.
func IsCanceled(w Workflow) bool {
	w.Reload()
	return w.GetStatus() == model.StatusCanceled
}

// shutdown abandons the workflows this monitor is running and releases their
// leases.
func (m *Monitor) shutdown() {
	m.doneOnce.Do(func() { close(m.done) })
	m.heldMu.Lock()
	held := maps.Clone(m.held)
	m.heldMu.Unlock()
	for id, h := range held {
		h.stopRenew()
		h.w.lost.Store(true) // start no more tasks; touch nothing
		m.eng.release(id, m.ID)
	}
	log.Main.Info("Workflow monitor stopped",
		log.D{"identifier": m.ID, "leasesReleased": len(held)})
}

func (m *Monitor) stopped() bool {
	select {
	case <-m.done:
		return true
	default:
		return false
	}
}

// launch claims a workflow and, if the claim succeeds, starts running it.
// It reports whether this monitor took the workflow.
func (m *Monitor) launch(w *model.Workflow) bool {
	if m.stopped() {
		return false
	}
	if ok, err := m.eng.claim(w.Id, m.ID, m.LeaseTTL); err != nil {
		log.Main.Error("could not claim workflow", log.D{"workflow": w.Id, "error": err.Error()})
		return false
	} else if !ok {
		return false //another monitor has it
	}
	// we hold the lease now; look at the workflow as it is now, not as it was polled
	loaded, err := m.eng.loadWorkflow(w.Id)
	runw := m.newWorkflow(loaded)
	if err != nil || (loaded.Status != model.StatusReady && loaded.Status != model.StatusRunning) {
		m.eng.release(w.Id, m.ID)
		return false
	}
	runw.owner = m.ID
	m.writeCache(loaded.Id.String())
	log.Main.Info("Workflow monitor initiating run of workflow",
		log.D{"monitor": m.ID, "workflow": loaded.Name, "id": loaded.Id, "status": loaded.Status})
	go m.runWorkflow(runw)
	return true
}

func (eng *Engine) SubmitWorkflow(wkfl *model.Workflow) error {
	if e := eng.SaveWorkflow(wkfl); e != nil {
		return e
	} else if wkfl.Id == uuid.Nil {
		//uh wut
		//CODE IS SO BAD
		return fmt.Errorf("submitted workflow but its id was nil")
	}
	if m := eng.defaultMonitor(); m != nil {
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
	//did it somehow finish while we were waiting?
	if taskIsFinished(task) {
		log.Main.Info("Task has been run already",
			log.D{
				"monitorId": m.ID,
				"task":      task.Key(),
				"workflow":  workflow.GetId(),
				"status":    task.GetStatus()})
		if taskCanRetry(task) {
			log.Main.Info("Task was waiting to be retried. Will run it again",
				log.D{
					"monitorId": m.ID,
					"task":      task.Key(),
					"workflow":  workflow.GetId(),
					"status":    task.GetStatus()})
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
		policy := policyFor(task, r)
		for {
			attempt := task.Attempt() + 1
			task.SetAttempt(attempt)
			var execError error
			if mode == taskRun {
				markTaskRunning(task)
				execError = r.Run(workflow)
			} else {
				execError = r.Monitor(workflow)
			}
			if execError == nil {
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
						"attempt":                attempt,
						"runtimeDurationSeconds": int(task.EndTime().Sub(task.StartTime()).Seconds()),
					})
				finalStatus = nil
				return
			}
			log.Main.Info("Workflow task failed",
				log.D{
					"mode":     mode,
					"workflow": workflow.GetId(),
					"task":     task.Key(),
					"attempt":  attempt,
					"error":    execError.Error()})
			lost := false
			if l, ok := workflow.(interface{ Lost() bool }); ok {
				lost = l.Lost()
			}
			if IsPermanent(execError) || attempt >= policy.MaxAttempts || lost {
				switch {
				case IsPermanent(execError):
					log.Main.Info("Task failed permanently; not retrying",
						log.D{"workflow": workflow.GetId(), "task": task.Key(), "error": execError.Error()})
				case attempt > 1:
					execError = fmt.Errorf("giving up after %d attempts: %w", attempt, execError)
				}
				hardFailTask(task, execError)
				finalStatus = execError
				return
			}
			// Another attempt: say so, wait out the backoff, run again. Always
			// Run, never Monitor: whatever we were watching has failed.
			wait := policy.Delay(attempt)
			softFailTask(task, fmt.Errorf("attempt %d of %d failed: %s. Retrying in %s",
				attempt, policy.MaxAttempts, execError, wait))
			m.eng.sleep(wait)
			mode = taskRun
		}
	}
}

func (m *Monitor) hasCache(id string) bool {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	_, has := m.cache[id]
	return has
}

func (eng *Engine) notifyWorkflowComplete(workflow Workflow) {
	notify := eng.Notifier
	if notify == nil {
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
	if err := notify(msg); err != nil {
		log.Main.Error("completion notifier failed", log.D{"workflow": workflow.GetId(), "error": err.Error()})
	}
}

func (m *Monitor) runWorkflow(workflow Workflow) {
	defer func() {
		select {
		case m.finished <- workflow:
		case <-m.done: // the monitor has shut down: nobody is listening
		}
	}()
	if impl, ok := workflow.(*wkflImpl); ok && impl.owner == m.ID {
		defer m.holdLease(impl)()
	}

	//start by seeing what state we've arrived in
	if workflow.Finished() {
		log.Main.Error("Received request to run workflow in non-runnable condition.",
			log.D{
				"workflow": workflow.WorkflowName(),
				"status":   workflow.GetStatus()})
		return
	}
	log.Main.Info("Beginning run of workflow",
		log.D{
			"status": workflow.GetStatus(),
			"name":   workflow.WorkflowName()})
	startWorkflow(workflow)
	if stoppedByRequest(workflow) {
		log.Main.Info("Workflow was paused or canceled before it started; not running it",
			log.D{"workflow": workflow.GetId(), "status": workflow.GetStatus()})
		return
	}
	tasks, te := workflow.WorkflowTasks()
	if te != nil {
		//a workflow with bad tasks will never succeed
		e := fmt.Errorf("workflow %s failed. %s", workflow.WorkflowName(), te.Error())
		log.Main.Info("Workflow tasks failed to order, can't run",
			log.D{"name": workflow.WorkflowName(), "error": e})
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

	//a workflow that was paused or canceled keeps that status: the tasks that
	//never ran were skipped because of it, not because anything failed
	if stoppedByRequest(workflow) {
		log.Main.Info("Workflow stopped by request",
			log.D{"workflow": workflow.WorkflowName(), "id": workflow.GetId(), "status": workflow.GetStatus()})
		return
	}
	//final status of workflow is success if everything succeeded, failure if
	//anything failed. The engine never re-runs a workflow by itself: use
	//resume or reset (restart.go).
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
		log.Main.Info("Workflow failed",
			log.D{
				"workflow": workflow.WorkflowName(),
				"id":       workflow.GetId(),
				"error":    e.Error()})
		hardFailWorkflow(workflow, e)
	}
}

func (m *Monitor) workflowFinishedMonitor() {
	chirp := time.NewTicker(5 * time.Minute)
	defer chirp.Stop()
	start := time.Now()
	for {
		select {
		case wf := <-m.finished:
			log.Main.Debug("Received workflow done notification",
				log.D{"workflow": wf.GetId()})

			// a workflow we lost (or abandoned at shutdown) did not finish here:
			// whoever has it now will report how it ends
			if l, ok := wf.(interface{ Lost() bool }); (!ok || !l.Lost()) && wf.Finished() {
				m.eng.notifyWorkflowComplete(wf)
			}
			m.deleteCache(wf.GetId())
		case <-chirp.C:
			log.Main.Debug("Workflow finish monitor heartbeat",
				log.D{"uptime": fmt.Sprintf("%.2f", time.Since(start).Seconds())})
		case <-m.done:
			return
		}
	}
}

func (m *Monitor) writeCache(id string) {
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	m.cache[id] = struct{}{}
}
