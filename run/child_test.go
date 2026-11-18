package run

import (
	"context"
	"strings"
	"testing"

	"github.com/aifimmunology/go-interlocutor"
	"github.com/aifimmunology/go-workflow-service/model"
)

func counts(t *testing.T) (workflows, tasks, data int) {
	t.Helper()
	n := func(l int, err error) int {
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	ws, err := testEng.stores.Workflows.Find(context.Background(), interlocutor.Filter{}, interlocutor.Page{})
	ts, err2 := testEng.stores.Tasks.Find(context.Background(), interlocutor.Filter{}, interlocutor.Page{})
	ds, err3 := testEng.stores.Data.Find(context.Background(), interlocutor.Filter{}, interlocutor.Page{})
	return n(len(ws), err), n(len(ts), err2), n(len(ds), err3)
}

func inlineChild(tasks ...map[string]any) map[string]any {
	ts := make([]any, len(tasks))
	for i, t := range tasks {
		ts[i] = t
	}
	return map[string]any{"workflow": map[string]any{"name": "child", "tasks": ts}}
}

func okTask(key string, deps ...string) map[string]any {
	t := map[string]any{"key": key, "executor": string(flakyExec), "payload": map[string]any{}}
	if len(deps) > 0 {
		t["dependsOn"] = deps
	}
	return t
}

func TestInlineChildWorkflowRunsInsideItsParent(t *testing.T) {
	flakyHealed.Store(true)
	defer flakyHealed.Store(false)
	parent := model.Workflow{Name: "parent", Class: workflowTestingClass, Tasks: []model.Task{
		{Key: "before", Executor: flakyExec, Payload: flakyPayload{}},
		{Key: "sub", Executor: model.WorkflowExecutor, DependsOn: []string{"before"},
			Payload: inlineChild(okTask("c1"), okTask("c2", "c1"))},
		{Key: "after", Executor: flakyExec, DependsOn: []string{"sub"}, Payload: flakyPayload{}},
	}}
	if err := testEng.SubmitWorkflow(&parent); err != nil {
		t.Fatal(err)
	}
	loaded, err := testEng.loadWorkflow(parent.Id)
	if err != nil {
		t.Fatal(err)
	}
	tasks, _ := testEng.getTasksForWorkflow(loaded)
	var sub *model.Task
	for i := range tasks {
		if tasks[i].Key == "sub" {
			sub = &tasks[i]
		}
	}
	// the inline body was replaced by a reference to a child created with the parent
	var cp ChildWorkflowPayload
	if err := testEng.NewWorkflowTask(sub).LoadConfig(&cp); err != nil || cp.Workflow != nil || cp.WorkflowId.String() == "" {
		t.Fatalf("payload not rewritten: %+v %v", sub.Payload, err)
	}
	child, err := testEng.loadWorkflow(cp.WorkflowId)
	if err != nil {
		t.Fatalf("child workflow was not created: %v", err)
	}
	if !strings.HasPrefix(child.Class, "child-workflow-") {
		t.Errorf("child class %q: nothing else should be able to claim it", child.Class)
	}
	waitForWorkflow(t, parent.Id)
	if p, _ := testEng.loadWorkflow(parent.Id); p.Status != model.StatusSucceeded {
		t.Fatalf("parent ended %s: %s", p.Status, testEng.NewRunWorkflow(p).GetMessage())
	}
	if c, _ := testEng.loadWorkflow(cp.WorkflowId); c.Status != model.StatusSucceeded {
		t.Errorf("child ended %s", c.Status)
	}
	if flakyCount("c1") != 1 || flakyCount("c2") != 1 {
		t.Errorf("child tasks ran %d and %d times", flakyCount("c1"), flakyCount("c2"))
	}
}

func TestFailedChildFailsParentTask(t *testing.T) {
	flakyHealed.Store(false)
	bad := okTask("child-bad")
	bad["payload"] = map[string]any{"failTimes": 100, "permanent": true}
	parent := model.Workflow{Name: "parent-bad-child", Class: workflowTestingClass, Tasks: []model.Task{
		{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(bad)}}}
	if err := testEng.SubmitWorkflow(&parent); err != nil {
		t.Fatal(err)
	}
	waitForWorkflow(t, parent.Id)
	p, _ := testEng.loadWorkflow(parent.Id)
	if p.Status != model.StatusHardFailed {
		t.Fatalf("parent should fail, was %s", p.Status)
	}
	// the workflow task is not retried (a finished child cannot be run again)
	if got := statuses(t, parent.Id)["sub"]; got != model.StatusHardFailed {
		t.Errorf("sub task %s", got)
	}
	if flakyCount("child-bad") != 1 {
		t.Errorf("child task ran %d times", flakyCount("child-bad"))
	}
}

func TestInlineChildRollsBackWithItsParent(t *testing.T) {
	w0, t0, d0 := counts(t)
	for name, wf := range map[string]model.Workflow{
		"bad executor inside the child": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "ok", Executor: flakyExec, Payload: flakyPayload{}},
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(
				okTask("a"), map[string]any{"key": "b", "executor": "No Such Executor"})}}},
		"a later task of the parent fails after the child was created": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(okTask("a"))},
			{Key: "zz", Executor: "No Such Executor", DependsOn: []string{"sub"}}}},
		"child with a dependency cycle": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(
				okTask("a", "b"), okTask("b", "a"))}}},
		"child with no tasks": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild()}}},
		"misspelt field in the child": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: map[string]any{"workflow": map[string]any{
				"name": "c", "taks": []any{}}}}}},
		"workflowId and workflow together": {Name: "p", Class: "rollback", Tasks: []model.Task{
			{Key: "sub", Executor: model.WorkflowExecutor, Payload: map[string]any{
				"workflowId": "00000000-0000-0000-0000-000000000001",
				"workflow":   map[string]any{"name": "c", "tasks": []any{okTask("a")}}}}}},
	} {
		wf := wf
		err := testEng.CreateWorkflow(&wf)
		if err == nil {
			t.Errorf("%s: should have been rejected", name)
			continue
		}
		if w, tk, d := counts(t); w != w0 || tk != t0 || d != d0 {
			t.Errorf("%s: left records behind: workflows %d->%d tasks %d->%d data %d->%d (%v)",
				name, w0, w, t0, tk, d0, d, err)
		}
	}
}

func TestInlineChildNestingIsBounded(t *testing.T) {
	w0, t0, d0 := counts(t)
	var task map[string]any = okTask("leaf")
	for i := 0; i < maxChildDepth+2; i++ {
		task = map[string]any{"key": "n", "executor": string(model.WorkflowExecutor),
			"payload": inlineChild(task)}
	}
	wf := model.Workflow{Name: "deep", Class: "rollback", Tasks: []model.Task{
		{Key: "top", Executor: model.WorkflowExecutor, Payload: inlineChild(task)}}}
	err := testEng.CreateWorkflow(&wf)
	if err == nil || !strings.Contains(err.Error(), "nested") {
		t.Fatalf("deep nesting should be rejected, got %v", err)
	}
	if w, tk, d := counts(t); w != w0 || tk != t0 || d != d0 {
		t.Errorf("left records behind: %d %d %d", w-w0, tk-t0, d-d0)
	}
}

func TestDryRunCreatesNothing(t *testing.T) {
	w0, t0, d0 := counts(t)
	wf := model.Workflow{Name: "dry", Class: workflowTestingClass, Data: model.DataMap{"a": 1}, Tasks: []model.Task{
		{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(okTask("a"))}}}
	if err := testEng.DryRunWorkflow(&wf); err != nil {
		t.Fatal(err)
	}
	if w, tk, d := counts(t); w != w0 || tk != t0 || d != d0 {
		t.Errorf("dry run left records behind: %d %d %d", w-w0, tk-t0, d-d0)
	}
	bad := model.Workflow{Name: "dry-bad", Tasks: []model.Task{{Key: "x", Executor: "No Such Executor"}}}
	if err := testEng.DryRunWorkflow(&bad); err == nil {
		t.Error("dry run should report an invalid workflow")
	}
	if w, tk, d := counts(t); w != w0 || tk != t0 || d != d0 {
		t.Errorf("failed dry run left records behind: %d %d %d", w-w0, tk-t0, d-d0)
	}
}

// An inline child must be Paused, in a class of its own, so that no monitor
// (including one that serves every class) starts it ahead of its parent.
func TestInlineChildIsPausedAndUnclaimable(t *testing.T) {
	parent := model.Workflow{Name: "parent-paused", Class: "nobody-serves-this", Tasks: []model.Task{
		{Key: "sub", Executor: model.WorkflowExecutor, Payload: inlineChild(okTask("a"))}}}
	if err := testEng.CreateWorkflow(&parent); err != nil {
		t.Fatal(err)
	}
	loaded, _ := testEng.loadWorkflow(parent.Id)
	tasks, _ := testEng.getTasksForWorkflow(loaded)
	var cp ChildWorkflowPayload
	if err := testEng.NewWorkflowTask(&tasks[0]).LoadConfig(&cp); err != nil {
		t.Fatal(err)
	}
	child, err := testEng.loadWorkflow(cp.WorkflowId)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != model.StatusPaused {
		t.Errorf("child status %s, want Paused", child.Status)
	}
	available, err := testEng.getAvailableWorkflows("") // what a monitor serving every class would see
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range available {
		if w.Id == child.Id {
			t.Error("a monitor serving every class could claim the child")
		}
	}
}
