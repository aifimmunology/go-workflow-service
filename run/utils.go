package run

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	"github.com/aifimmunology/go-workflow-service/model"
	"github.com/aifimmunology/go-workflow-service/store"

	"github.com/google/uuid"
	"gonum.org/v1/gonum/graph"
	"gonum.org/v1/gonum/graph/simple"
	"gonum.org/v1/gonum/graph/topo"
)

const wkflEngine = "Workflow Engine"

type taskNode struct {
	id   int64
	task model.Task
}

func (t *taskNode) ID() int64 {
	return t.id
}

func (t *taskNode) String() string {
	return fmt.Sprintf("%d (%s)", t.ID(), t.task.Id)
}

// tracker remembers what a save created, so a failed save can undo it. A nil
// tracker records nothing.
type tracker struct {
	eng                           *Engine
	taskIDs, dataIDs, workflowIDs []uuid.UUID
	depth                         int // nesting of inline child workflows being created
}

func (tr *tracker) workflow(id uuid.UUID) {
	if tr != nil {
		tr.workflowIDs = append(tr.workflowIDs, id)
	}
}

func (tr *tracker) task(id uuid.UUID) {
	if tr != nil {
		tr.taskIDs = append(tr.taskIDs, id)
	}
}

func (tr *tracker) data(id uuid.UUID) {
	if tr != nil {
		tr.dataIDs = append(tr.dataIDs, id)
	}
}

// rollback deletes everything recorded. Best effort: failures are logged.
func (tr *tracker) rollback() {
	if tr == nil {
		return
	}
	ctx := context.Background()
	gone := func(err error) bool { return err == nil || interlocutor.KindOf(err) == interlocutor.KindNotFound }
	for _, id := range tr.workflowIDs {
		if _, err := tr.eng.stores.Workflows.Delete(ctx, id); !gone(err) {
			log.Main.Error("rollback: could not delete workflow", log.D{"workflow": id, "error": err.Error()})
		}
	}
	for _, id := range tr.taskIDs {
		if _, err := tr.eng.stores.Tasks.Delete(ctx, id); !gone(err) {
			log.Main.Error("rollback: could not delete task", log.D{"task": id, "error": err.Error()})
		}
	}
	for _, id := range tr.dataIDs {
		if _, err := tr.eng.stores.Data.Delete(ctx, id); !gone(err) {
			log.Main.Error("rollback: could not delete data", log.D{"data": id, "error": err.Error()})
		}
	}
	*tr = tracker{eng: tr.eng}
}

func (eng *Engine) SaveData(d *model.Data) error {
	if d == nil {
		return fmt.Errorf("data was nil. Nothing to save")
	}
	_, e := eng.saveDataTx(d.Id, d, nil)
	return e
}

func (eng *Engine) saveDataInternal(id uuid.UUID, d *model.Data) (uuid.UUID, error) {
	return eng.saveDataTx(id, d, nil)
}

// saveDataTx creates the data record (or updates it, if id is set), recording
// a creation in tr.
func (eng *Engine) saveDataTx(id uuid.UUID, d *model.Data, tr *tracker) (uuid.UUID, error) {
	if d == nil || d.D == nil {
		return id, nil
	}
	ctx := context.Background()
	if id != uuid.Nil {
		current, de := eng.loadData(id)
		if de != nil {
			return uuid.Nil, interlocutor.BadRequest("unable to load existing data %s, cannot save new data. %s",
				id, de.Error())
		}
		//privilege newly set data over saved data, probably?
		for k, v := range current.D {
			if _, has := d.D[k]; !has {
				d.D[k] = v
			}
		}
		d.Id = id
		_, e := eng.stores.Data.Update(ctx, id, store.PatchOf(d), nil)
		return id, e
	}
	d.Id = uuid.New()
	_ = d.ValidateCreate()
	created, e := eng.stores.Data.Create(ctx, d)
	if e != nil {
		d.Id = uuid.Nil
		return uuid.Nil, e
	}
	d.Id = created.Id
	tr.data(d.Id)
	return d.Id, nil
}

func (eng *Engine) SaveTask(t *model.Task) error { return eng.saveTaskTx(t, nil, false) }

func (eng *Engine) saveTaskTx(t *model.Task, tr *tracker, forceCreate bool) (err error) {
	own := tr == nil
	if own {
		tr = &tracker{eng: eng}
	}
	creating := forceCreate || t.Id == uuid.Nil
	origData := t.OutputDataId
	defer func() {
		if err != nil {
			if own {
				tr.rollback()
			}
			t.OutputDataId = origData
		}
	}()
	// a task that can't be run is rejected now, not when its workflow runs
	runner, e := eng.getTaskRunner(t)
	if e != nil {
		return interlocutor.BadRequest("%s", e.Error())
	}
	if creating {
		if e := eng.createInlineChild(t, tr); e != nil {
			return e
		}
	}

	//save any data that came in attached to the object
	id, e := eng.saveDataTx(t.OutputDataId, &model.Data{D: t.Data}, tr)
	if e != nil {
		return e
	}
	t.OutputDataId = id
	t.Data = nil

	t.AuditInfo.Set(wkflEngine)
	//set expected runtime if the client didn't set them
	if t.ExpectedRunMinutes == 0 {
		//set a dummy task so we can get the expected runtime
		runner.SetTask(&workflowTaskImpl{Task: t, eng: eng})
		t.ExpectedRunMinutes = int(runner.ExpectedRuntime().Minutes())
	}
	ctx := context.Background()
	if creating {
		if t.Id == uuid.Nil {
			t.Id = uuid.New()
		}
		if e := t.ValidateCreate(); e != nil {
			t.Id = uuid.Nil
			return e
		}
		created, e := eng.stores.Tasks.Create(ctx, t)
		if e != nil {
			t.Id = uuid.Nil
			return e
		}
		t.Id = created.Id
		tr.task(t.Id)
		return nil
	}
	_, e = eng.stores.Tasks.Update(ctx, t.Id, store.PatchOf(t), nil)
	return e
}

// NB: SaveWorkflow, SaveTask, and SaveData are exported because it's handy
// for creating mock workflows in unit tests
func (eng *Engine) SaveWorkflow(w *model.Workflow) error { return eng.saveWorkflow(w, "") }

// CreateWorkflow is how a workflow is submitted: it creates the workflow's
// Tasks (in dependency order) and Data first, then the workflow itself with
// their ids, then writes the workflow id back into each task. If anything
// fails, everything it created is deleted again and the error is returned.
// Unlike SaveWorkflow it creates even if w.Id is already set.
func (eng *Engine) CreateWorkflow(w *model.Workflow) error { return eng.saveWorkflowTx(w, "", true) }

func (eng *Engine) saveWorkflow(w *model.Workflow, owner string) error {
	return eng.saveWorkflowTx(w, owner, w.Id == uuid.Nil)
}

// saveWorkflowTx saves a workflow. With a non-empty owner the save is fenced:
// it only happens if owner still holds the workflow's lease, otherwise
// ErrLeaseLost.
func (eng *Engine) saveWorkflowTx(w *model.Workflow, owner string, create bool) error {
	return eng.saveWorkflowIn(w, owner, create, nil)
}

// saveWorkflowIn is saveWorkflowTx with an optional tracker from the caller. A
// caller that passes one (an inline child workflow being created for its
// parent, or a dry run) owns the rollback: this call records what it creates
// in the tracker and leaves the undoing to the caller.
func (eng *Engine) saveWorkflowIn(w *model.Workflow, owner string, create bool, shared *tracker) (err error) {
	tr, own := shared, shared == nil
	if own {
		tr = &tracker{eng: eng}
	}
	if create {
		// A new workflow gets new records. Nothing in what a client sends can
		// point at tasks or data that already exist (their ids, a task list, a
		// data id): they would be adopted or overwritten, and tasks and data
		// can be changed only by the engine.
		w.TaskIds, w.DataId = nil, uuid.Nil
		for i := range w.Tasks {
			t := &w.Tasks[i]
			t.Id, t.OutputDataId, t.WorkflowId = uuid.Nil, uuid.Nil, uuid.Nil
			t.Messages, t.StartTime, t.EndTime = nil, time.Time{}, time.Time{}
		}
	}
	origTaskIDs, origDataID, origTasks, origData := len(w.TaskIds), w.DataId, w.Tasks, w.Data
	defer func() {
		if err != nil {
			createdTasks := slices.Clone(tr.taskIDs)
			if own {
				tr.rollback()
			}
			//leave w as we found it so the caller can fix it and try again
			w.TaskIds, w.DataId, w.Tasks, w.Data = w.TaskIds[:origTaskIDs], origDataID, origTasks, origData
			for i := range w.Tasks {
				if slices.Contains(createdTasks, w.Tasks[i].Id) {
					w.Tasks[i].Id = uuid.Nil
				}
			}
		}
	}()
	if create {
		if err := w.ValidateCreate(); err != nil {
			return err
		}
	}
	var newTasks []uuid.UUID
	if len(w.Tasks) > 0 {
		//make sure these tasks can be ordered before we save any of them
		if e := orderTasks(w.Tasks); e != nil {
			return interlocutor.BadRequest("%s", e.Error())
		}
		for idx := range w.Tasks {
			if e := eng.saveTaskTx(&(w.Tasks[idx]), tr, false); e != nil {
				return annotate(e, "task %q", w.Tasks[idx].Key)
			}
			log.Main.Info("Created new task for workflow",
				log.D{"workflow": w.Name, "task": w.Tasks[idx].Id, "name": w.Tasks[idx].Key})
			w.TaskIds = append(w.TaskIds, w.Tasks[idx].Id)
			newTasks = append(newTasks, w.Tasks[idx].Id)
		}
	}
	id, e := eng.saveDataTx(w.DataId, &model.Data{Class: w.Class, D: w.Data}, tr)
	if e != nil {
		return e
	}
	w.DataId = id
	if w.Status == "" {
		w.Status = model.StatusReady
	}
	w.AuditInfo.Set(wkflEngine)

	ctx := context.Background()
	toSave := *w
	toSave.Tasks, toSave.Data = nil, nil
	if create {
		generated := w.Id == uuid.Nil
		if generated {
			w.Id = uuid.New()
			toSave.Id = w.Id
		}
		created, e := eng.stores.Workflows.Create(ctx, &toSave)
		if e != nil {
			if generated {
				w.Id = uuid.Nil
			}
			return e
		}
		w.Id = created.Id
		// the workflow exists: if what follows fails it must go too
		tr.workflow(w.Id)
		defer func() {
			if err != nil && generated {
				w.Id = uuid.Nil
			}
		}()
	} else {
		var cond interlocutor.Filter
		if owner != "" {
			cond = interlocutor.Filter{"claimedBy": owner}
		}
		patch := store.PatchOf(&toSave)
		if owner != "" {
			// a monitor changes status only through SetStatus, which will not
			// override a pause or cancel; saving its copy must not either
			delete(patch, "status")
		}
		if _, e := eng.stores.Workflows.Update(ctx, w.Id, patch, cond); e != nil {
			return fenced(e)
		}
	}
	// tell each new task which workflow it belongs to
	for _, tid := range newTasks {
		if _, e := eng.stores.Tasks.Update(ctx, tid, interlocutor.Patch{"workflowId": w.Id}, nil); e != nil {
			return fmt.Errorf("could not attach task %s to workflow %s: %w", tid, w.Id, e)
		}
	}
	for i := range w.Tasks {
		w.Tasks[i].WorkflowId = w.Id
	}
	w.Tasks, w.Data = nil, nil
	return nil
}

func (eng *Engine) getAvailableWorkflows(class string) ([]model.Workflow, error) {
	f := interlocutor.Filter{
		"status": map[string]any{"$in": []any{
			string(model.StatusReady),
			string(model.StatusRunning)}}}
	if class != "" { // empty class monitors every class
		f["class"] = class
	}
	return eng.getWorkflowsForQueryFilter(f)
}

func (eng *Engine) getTasksForWorkflow(workflow *model.Workflow) ([]model.Task, error) {
	if len(workflow.TaskIds) == 0 {
		return nil, fmt.Errorf("workflow %s, id %s contains no tasks", workflow.Name, workflow.Id)
	}
	ids := make([]any, len(workflow.TaskIds))
	for i, id := range workflow.TaskIds {
		ids[i] = id
	}
	return eng.stores.Tasks.Find(context.Background(),
		interlocutor.Filter{"id": map[string]any{"$in": ids}}, interlocutor.Page{})
}

func (eng *Engine) getWorkflowsForQueryFilter(filter interlocutor.Filter) ([]model.Workflow, error) {
	return eng.stores.Workflows.Find(context.Background(), filter, interlocutor.Page{})
}

func (eng *Engine) loadData(dataId uuid.UUID) (*model.Data, error) {
	return eng.stores.Data.Get(context.Background(), dataId)
}

func (eng *Engine) loadTask(taskId uuid.UUID) (*model.Task, error) {
	return eng.stores.Tasks.Get(context.Background(), taskId)
}

func (eng *Engine) loadWorkflow(wid uuid.UUID) (*model.Workflow, error) {
	return eng.stores.Workflows.Get(context.Background(), wid)
}

func getTaskGraph(tasks []model.Task) (*simple.DirectedGraph, error) {
	g := simple.NewDirectedGraph()
	nodes := map[string]*taskNode{}
	for idx, task := range tasks {
		tn := &taskNode{id: int64(idx), task: task}
		g.AddNode(tn)
		if _, has := nodes[task.Key]; has {
			return nil,
				fmt.Errorf("found two tasks with key %s in task list. Task keys must be unique",
					task.Key)
		}
		nodes[task.Key] = tn
	}
	for _, tn := range nodes {
		seen := map[string]any{}
		for _, d := range tn.task.DependsOn {
			if d == tn.task.Key {
				return nil, fmt.Errorf("task %s depends on itself. Cannot order tasks", d)
			} else if dn, has := nodes[d]; !has {
				return nil, fmt.Errorf("task %s depends on unknown task %s. Cannot order tasks",
					tn.task.Key, d)
			} else if _, saw := seen[d]; saw {
				return nil, fmt.Errorf("workflow task %s depends on task %s multiple times",
					tn.task.Key, d)
			} else {
				seen[d] = nil
				//set the direction so that we go from
				// thing that has to run first => thing that depends on it
				g.SetEdge(g.NewEdge(dn, tn))
			}
		}
	}
	return g, nil
}

func orderTasks(tasks []model.Task) error {
	if dg, e := getTaskGraph(tasks); e != nil {
		return e
	} else if sorted, e := topo.Sort(dg); e != nil {
		return fmt.Errorf("cannot order workflow tasks. %s", e.Error())
	} else {
		for idx, node := range sorted {
			if tn, is := node.(*taskNode); !is {
				//As above. SO BAD
				return fmt.Errorf(
					"could not cast graph node %T back to task after sorting, cannot order tasks",
					node)
			} else {
				tasks[idx] = tn.task
			}
		}
		return nil
	}
}

func (eng *Engine) getTaskRunner(task *model.Task) (TaskRunner, error) {
	eng.runnersMu.RLock()
	r, has := eng.runners[task.Executor]
	eng.runnersMu.RUnlock()
	if has {
		// create a new instance of the runner
		rt := reflect.New(r.Elem()).Interface()
		if runner, ok := rt.(TaskRunner); !ok {
			return nil, fmt.Errorf("cannot cast %T registered as TaskRunner %s for task %s ",
				rt,
				task.Executor,
				task.Key)
		} else {
			return runner, nil
		}
	}
	return nil, fmt.Errorf("executor %q for task %q has not been implemented", task.Executor, task.Key)
}

func uuidFromTags(tags map[string]string, key string) (uuid.UUID, error) {
	if s, has := tags[key]; !has {
		return uuid.Nil, fmt.Errorf("%s was not set in workflow tags", key)
	} else if u, ue := uuid.Parse(s); ue != nil {
		return uuid.Nil, fmt.Errorf("value %s for %s was not a valid UUID. %s",
			s, key, ue.Error())
	} else {
		return u, nil
	}
}

func graphNode2TaskRunTime(node graph.Node) int {
	if tn, ist := node.(*taskNode); !ist {
		log.Main.Error("Could not cast graph node to task, cannot determine runtime",
			log.D{"nodeType": fmt.Sprintf("%T", node)})
		return 0
	} else {
		return tn.task.ExpectedRunMinutes
	}
}

// annotate prefixes a client-facing error's message with context, keeping its
// kind (so a 400 stays a 400); other errors are wrapped as usual.
func annotate(err error, format string, args ...any) error {
	ctx := fmt.Sprintf(format, args...)
	var ie *interlocutor.Error
	if errors.As(err, &ie) && ie.Kind != interlocutor.KindInternal {
		// same cause as the original, not the original as the cause: the
		// message would repeat itself
		return &interlocutor.Error{Kind: ie.Kind, Message: ctx + ": " + ie.Message, Err: ie.Err}
	}
	return fmt.Errorf("%s: %w", ctx, err)
}
