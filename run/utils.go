package run

import (
	"context"
	"fmt"
	"reflect"
	"sync"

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

var (
	stores   *store.Stores
	storesMu sync.RWMutex
)

// Init gives the engine its database. Call it once before submitting or
// monitoring workflows.
func Init(s *store.Stores) {
	storesMu.Lock()
	defer storesMu.Unlock()
	stores = s
}

func db() *store.Stores {
	storesMu.RLock()
	defer storesMu.RUnlock()
	if stores == nil {
		panic("run.Init has not been called")
	}
	return stores
}

type Saver interface {
	Save() error
}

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

func SaveData(d *model.Data) error {
	if d == nil {
		return fmt.Errorf("data was nil. Nothing to save")
	}
	_, e := saveDataInternal(d.Id, d)
	return e
}

func saveDataInternal(id uuid.UUID, d *model.Data) (uuid.UUID, error) {
	if d == nil || d.D == nil {
		return id, nil
	}
	ctx := context.Background()
	if id != uuid.Nil {
		if current, de := loadData(id); de != nil {
			return uuid.Nil, fmt.Errorf("unable to load existing data %s, cannot save new data. %s",
				id, de.Error())
		} else {
			//privilege newly set data over saved data, probably?
			for k, v := range current.D {
				if _, has := d.D[k]; !has {
					d.D[k] = v
				}
			}
			d.Id = id
		}
		_, e := db().Data.Update(ctx, id, store.PatchOf(d), nil)
		return id, e
	}
	d.Id = uuid.New()
	_ = d.ValidateCreate()
	created, e := db().Data.Create(ctx, d)
	if e != nil {
		return uuid.Nil, e
	}
	d.Id = created.Id
	return d.Id, nil
}

func SaveTask(t *model.Task) error {
	creating := t.Id == uuid.Nil
	if creating {
		//do we have a payload that saves?
		if ps, is := t.Payload.(Saver); is {
			if e := ps.Save(); e != nil {
				return fmt.Errorf("could not save task payload, cannot save task. %s", e.Error())
			}
			log.Main.Info("Saved task payload", log.D{"task": t.Key, "executor": t.Executor.String()})
		}
	}

	//save any data that came in attached to the object
	if id, e := saveDataInternal(t.OutputDataId, &model.Data{D: t.Data}); e != nil {
		return e
	} else {
		t.OutputDataId = id
	}

	t.AuditInfo.Set(wkflEngine)
	//set expected runtime if the client didn't set them
	if t.ExpectedRunMinutes == 0 {
		//If getting the runner fails, the task run is going to fail anyway
		//So we should not save this task
		runner, e := getTaskRunner(t)
		if e != nil {
			return e
		}
		//set a dummy task so we can get the expected runtime
		runner.SetTask(&workflowTaskImpl{Task: t})
		t.ExpectedRunMinutes = int(runner.ExpectedRuntime().Minutes())
	}
	ctx := context.Background()
	if creating {
		t.Id = uuid.New()
		if e := t.ValidateCreate(); e != nil {
			t.Id = uuid.Nil
			return e
		}
		created, e := db().Tasks.Create(ctx, t)
		if e != nil {
			t.Id = uuid.Nil
			return e
		}
		t.Id = created.Id
		return nil
	}
	_, e := db().Tasks.Update(ctx, t.Id, store.PatchOf(t), nil)
	return e
}

// NB: SaveWorkflow, SaveTask, and SaveData are exported because it's handy
// for creating mock workflows in unit tests
func SaveWorkflow(w *model.Workflow) error { return saveWorkflow(w, "") }

// saveWorkflow saves a workflow. With a non-empty owner the save is fenced:
// it only happens if owner still holds the workflow's lease, otherwise
// ErrLeaseLost.
func saveWorkflow(w *model.Workflow, owner string) error {
	if len(w.Tasks) > 0 {
		//make sure these tasks can be ordered before we save any of them
		if e := orderTasks(w.Tasks); e != nil {
			return e
		}
		for idx := range w.Tasks {
			if e := SaveTask(&(w.Tasks[idx])); e != nil {
				return e
			} else if w.Tasks[idx].Id == uuid.Nil {
				return fmt.Errorf("task for workflow %s was created, but had no task Id", w.Name)
			} else {
				log.Main.Info("Created new task for workflow",
					log.D{"workflow": w.Name, "task": w.Tasks[idx].Id, "name": w.Tasks[idx].Key})
				w.TaskIds = append(w.TaskIds, w.Tasks[idx].Id)
			}
		}
		w.Tasks = nil
	}
	if id, e := saveDataInternal(w.DataId, &model.Data{Class: w.Class, D: w.Data}); e != nil {
		return e
	} else {
		w.DataId = id
		w.Data = nil
	}
	if w.Status == "" {
		w.Status = model.StatusReady
	}
	w.AuditInfo.Set(wkflEngine)

	ctx := context.Background()
	if w.Id == uuid.Nil {
		w.Id = uuid.New()
		_ = w.ValidateCreate() // starts unclaimed
		created, e := db().Workflows.Create(ctx, w)
		if e != nil {
			w.Id = uuid.Nil
			return e
		}
		w.Id = created.Id
		return nil
	}
	var cond interlocutor.Filter
	if owner != "" {
		cond = interlocutor.Filter{"claimedBy": owner}
	}
	_, e := db().Workflows.Update(ctx, w.Id, store.PatchOf(w), cond)
	return fenced(e)
}

func getAvailableWorkflows(class string) ([]model.Workflow, error) {
	f := interlocutor.Filter{
		"status": map[string]any{"$in": []any{
			string(model.StatusReady),
			string(model.StatusRunning),
			string(model.StatusSoftFailed)}}}
	if class != "" { // empty class monitors every class
		f["class"] = class
	}
	return getWorkflowsForQueryFilter(f)
}

func getTasksForWorkflow(workflow *model.Workflow) ([]model.Task, error) {
	if len(workflow.TaskIds) == 0 {
		return nil, fmt.Errorf("workflow %s, id %s contains no tasks", workflow.Name, workflow.Id)
	}
	ids := make([]any, len(workflow.TaskIds))
	for i, id := range workflow.TaskIds {
		ids[i] = id
	}
	return db().Tasks.Find(context.Background(),
		interlocutor.Filter{"id": map[string]any{"$in": ids}}, interlocutor.Page{})
}

func getWorkflowsForQueryFilter(filter interlocutor.Filter) ([]model.Workflow, error) {
	return db().Workflows.Find(context.Background(), filter, interlocutor.Page{})
}

func loadData(dataId uuid.UUID) (*model.Data, error) {
	return db().Data.Get(context.Background(), dataId)
}

func loadTask(taskId uuid.UUID) (*model.Task, error) {
	return db().Tasks.Get(context.Background(), taskId)
}

func loadWorkflow(wid uuid.UUID) (*model.Workflow, error) {
	return db().Workflows.Get(context.Background(), wid)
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

func getTaskRunner(task *model.Task) (TaskRunner, error) {
	if r, has := taskRunnerMap[task.Executor]; has {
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
	return nil, fmt.Errorf("executor %s for task %s (%v) has not been implemented",
		task.Executor,
		task.Key,
		task)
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
