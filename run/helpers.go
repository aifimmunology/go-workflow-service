package run

import (
	"fmt"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	"github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
	"gonum.org/v1/gonum/graph"
	"gonum.org/v1/gonum/graph/simple"
	"gonum.org/v1/gonum/graph/topo"
)

func (eng *Engine) GetWorkflow(id uuid.UUID) (Workflow, error) {
	if w, le := eng.loadWorkflow(id); le != nil {
		return nil, fmt.Errorf("couldn't load workflow %s. %s", id, le.Error())
	} else {
		return &wkflImpl{Wkfl: w, eng: eng}, nil
	}
}

func (eng *Engine) CalculateExpectedWorkflowRuntime(wid uuid.UUID) time.Duration {
	wkfl, we := eng.loadWorkflow(wid)
	if we != nil {
		log.Main.Error("Could not load workflow to calculate expected runtime",
			log.D{"workflow": wid, "error": we.Error()})
		return 0
	}
	tasks, te := eng.getTasksForWorkflow(wkfl)
	if te != nil {
		log.Main.Error("Could not load workflow tasks to calculate expected runtime",
			log.D{"workflow": wid, "error": te.Error()})
		return 0
	}

	if len(tasks) == 1 {
		return time.Duration(tasks[0].ExpectedRunMinutes) * time.Minute
	}
	fakeMins := 0
	//calculate this in case any of the things below fail
	for _, t := range tasks {
		fakeMins += t.ExpectedRunMinutes
	}
	defaultDuration := time.Duration(fakeMins) * time.Minute
	g, se := getTaskGraph(tasks)
	if se != nil {
		//just revert to a sum in this case
		log.Main.Error("Could not sort workflow tasks to calculate expected runtime",
			log.D{
				"total":    fakeMins,
				"workflow": wid,
				"error":    se.Error()})
		return defaultDuration
	}

	innerVisits := map[int64]any{}
	outerVisits := map[int64]any{}
	var times []int
	var traverse func(g *simple.DirectedGraph, node graph.Node, mins int)
	traverse = func(g *simple.DirectedGraph, node graph.Node, mins int) {
		innerVisits[node.ID()] = nil
		outerVisits[node.ID()] = nil
		mins += graphNode2TaskRunTime(node)

		// Explore all neighbors
		neighbors := g.From(node.ID())
		isTerminal := true
		for neighbors.Next() {
			neighbor := neighbors.Node()
			if _, did := innerVisits[neighbor.ID()]; !did {
				isTerminal = false
				traverse(g, neighbor, mins)
			}
		}
		if isTerminal {
			//this had no more neighbors, so whatever total time we've got is a path through
			times = append(times, mins)
		}
		// Backtrack
		delete(innerVisits, node.ID())
	}
	if sorted, e := topo.Sort(g); e != nil {
		log.Main.Error("Could not sort tasks to calculate expected runtime. Returning default",
			log.D{
				"default":  fakeMins,
				"workflow": wid,
				"error":    e.Error()})
		return defaultDuration
	} else {
		for _, node := range sorted {
			//if we've seen a task already on a path traversal,
			//we don't have to start there -- some path already went through it
			if _, did := outerVisits[node.ID()]; !did {
				traverse(g, node, 0)
			}
		}
	}
	log.Main.Debug("Calculated workflow expected runtimes",
		log.D{"workflow": wid,
			"paths": len(times)})

	max := 0
	for _, t := range times {
		if t > max {
			max = t
		}
	}
	if max == 0 {
		//UH WHUT WHY
		log.Main.Error(
			"Got zero as max expected runtime for workflow, reverting to sum of task runtimes",
			log.D{
				"workflow": wid,
				"total":    fakeMins,
				"paths":    len(times)})
		return defaultDuration
	}
	return time.Duration(max) * time.Minute
}

func RemoveWorkflowTask(wkfl *model.Workflow, taskKey string) error {
	var dependsOn []string
	okay := false
	for i, t := range wkfl.Tasks {
		if t.Key == taskKey {
			log.Main.Info("Removing task from workflow",
				log.D{"workflow": wkfl.Id, "task": taskKey})
			dependsOn = t.DependsOn
			wkfl.Tasks = append(wkfl.Tasks[:i], wkfl.Tasks[i+1:]...)
			okay = true
			break
		}
	}
	if !okay {
		return fmt.Errorf("task %s not found in workflow %s", taskKey, wkfl.Name)
	}

	for i, t := range wkfl.Tasks {
		//see if any tasks depended on the removed task. If so, they now depend on its dependencies
		for j, d := range t.DependsOn {
			if d == taskKey {
				wkfl.Tasks[i].DependsOn = append(t.DependsOn[:j], t.DependsOn[j+1:]...)
				if len(dependsOn) > 0 {
					wkfl.Tasks[i].DependsOn = append(wkfl.Tasks[i].DependsOn, dependsOn...)
					//remove duplicates
					depMap := map[string]bool{}
					for _, nd := range wkfl.Tasks[i].DependsOn {
						depMap[nd] = true
					}
					newDeps := []string{}
					for nd := range depMap {
						newDeps = append(newDeps, nd)
					}
					wkfl.Tasks[i].DependsOn = newDeps
				}
			}
		}
	}
	return nil
}

// GetTask loads a task by id.
// LoadWorkflow returns the stored workflow record.
func (eng *Engine) LoadWorkflow(id uuid.UUID) (*model.Workflow, error) { return eng.loadWorkflow(id) }

func (eng *Engine) GetTask(id uuid.UUID) (*model.Task, error) { return eng.loadTask(id) }
