package run

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/conv"
	"github.com/aifimmunology/go-workflow-service/internal/log"
	workflow "github.com/aifimmunology/go-workflow-service/model"

	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

// NB: I have implemented template vars that can be filled in as the workflow runs
//
//	Right now they can come from either the workflow or tasks, and tags or data
//  e.g. ${workflow.data.astruct.afield} or ${tasks.thisIsATaskKey.tags.mytag} or whatever
//  The sources could be easily expanded as needed

var (
	variableRegex     = regexp.MustCompile(`\$\{([^}]+)\}`)
	justVariableRegex = regexp.MustCompile(fmt.Sprintf("^%s$", variableRegex.String()))
	validFirstTokens  = map[string]any{"workflow": nil, "tasks": nil}
)

//Parse the workflow from yaml without submitting it
//You might wish to do this if you want to modify it programmatically first
//(like, e.g., removing or adding tasks or adding data or tags or whatever)

func ParseWorkflowFromYaml(
	yamlPath string,
	templateVars map[string]any) (*workflow.Workflow, error) {
	b, err := os.ReadFile(yamlPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read yaml file %s: %w", yamlPath, err)
	}
	wf, err := ParseWorkflowYAML(b, templateVars)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", yamlPath, err)
	}
	return wf, nil
}

// ParseWorkflowYAML turns a workflow definition (YAML, or JSON, which YAML
// includes) into a Workflow without saving it. ${name} is replaced from
// templateVars first; ${workflow...} and ${tasks...} are left for run time; any
// other variable is an error. Fields the definition does not know are errors
// too, so a misspelt `dependsOn` or `retry` is caught here and not ignored.
func ParseWorkflowYAML(b []byte, templateVars map[string]any) (*workflow.Workflow, error) {
	var syntax any
	if err := yaml.Unmarshal(b, &syntax); err != nil {
		return nil, fmt.Errorf("invalid workflow definition: %w", err)
	}
	if _, ok := syntax.(map[string]any); !ok {
		return nil, fmt.Errorf("invalid workflow definition: the document must be a mapping with a name and tasks")
	}
	nb, err := ReplaceTemplateVarsOptimized(b, templateVars)
	if err != nil {
		return nil, fmt.Errorf("could not replace template variables: %w", err)
	}
	wf := workflow.Workflow{}
	dec := yaml.NewDecoder(bytes.NewReader(nb))
	dec.KnownFields(true)
	if err := dec.Decode(&wf); err != nil {
		return nil, fmt.Errorf("invalid workflow definition: %w", err)
	}
	return &wf, nil
}

func ReplaceTemplateVarsOptimized(
	bytes []byte,
	templateVars map[string]any) ([]byte, error) {
	var yamlMap map[string]any
	if err := yaml.Unmarshal(bytes, &yamlMap); err != nil {
		return nil, err
	}

	replacerPairs := make([]string, 0, len(templateVars)*2)
	for k, v := range templateVars {
		replacerPairs = append(replacerPairs, fmt.Sprintf("${%s}", k), fmt.Sprintf("%v", v))
	}

	// Use strings.Replacer for efficient replacement
	replacer := strings.NewReplacer(replacerPairs...)

	var recursiveReplace func(any, map[string]any) any
	recursiveReplace = func(value any, templateVars map[string]any) any {
		switch value := value.(type) {
		case map[string]any:
			for k, v := range value {
				value[k] = recursiveReplace(v, templateVars)
			}
			return value
		case []any:
			for i, v := range value {
				value[i] = recursiveReplace(v, templateVars)
			}
			return value
		case string:
			// We have three cases:
			//
			//     1) The string contains no variables
			//     2) The string is a single variable by itself (i.e. "${someVar}")
			//     3) The string contains multiple variables and/or other text (i.e. "Hello ${name}", "${var1}${var2}")
			//
			// For case 2, we can replace the string with whatever type the variable is, including maps
			// For case 3, the variables' string representations must be injected into the string. While nothing
			// prevents a developer from using maps or arrays as arguments in this case, the results will likely break
			// downstream logic

			if justVariableRegex.MatchString(value) { // case 2
				varName := strings.TrimPrefix(strings.TrimSuffix(value, "}"), "${")
				if val, has := templateVars[varName]; has {
					return val
				} else {
					// Uh oh! We found a variable in the template that the user didn't include a value for.
					// Just pass the raw variable along for now; we'll handle it later.
					return value
				}
			}
			return replacer.Replace(value) // cases 1 & 3
		case int,
			int8,
			int16,
			int32,
			int64,
			uint,
			uint8,
			uint16,
			uint32,
			uint64,
			float32,
			float64,
			bool,
			uuid.UUID,
			time.Time:
			return value
		case nil:
			return nil
		default:
			rType := reflect.TypeOf(value)
			if rType.Kind() != reflect.Slice {
				return value // idk what this is, but we'll give it to you!
			}

			// Backwards compatibility: if you passed us a slice that isn't []any, we'll convert it to an []any and do
			// the switch statement again
			rVal := reflect.ValueOf(value)
			res := make([]any, 0, rVal.Len())
			for i := 0; i < rVal.Len(); i++ {
				res = append(res, rVal.Index(i).Interface())
			}

			return recursiveReplace(res, templateVars)
		}
	}

	content, err := yaml.Marshal(recursiveReplace(yamlMap, templateVars))
	if err != nil {
		return nil, err
	}

	// We've already replaced all variables in the template that were specified in templateVars.
	// If there are any remaining variable definitions in the YAML,
	// these variables were missing from templateVars.
	var matches [][]string = variableRegex.FindAllStringSubmatch(string(content), -1)
	missingVars := map[string]struct{}{}
	for _, match := range matches {
		if len(match) >= 2 { // regex will match ["${varName}", "varName"]
			//validate that the things we are missing are things we can fill in as the workflow runs
			//i.e. they must be of the form ${workflow.data.astruct.afield} or ${tasks.thisIsATaskKey.tags.mytag} or whatever
			//as specified above
			if isValidRuntimeVar(match[1]) {
				log.Main.Info("Found run-time template variable for workflow",
					log.D{"variable": match[1]})
			} else {
				log.Main.Info("Found invalid template variable in workflow",
					log.D{"variable": match[1]})
				missingVars[match[1]] = struct{}{}
			}
		}
	}
	if len(missingVars) > 0 {
		err = fmt.Errorf("missing or invalid template variables: %v", slices.Sorted(maps.Keys(missingVars)))
	}

	return content, err
}

// SubmitWorkflowFromYaml reads a workflow definition from YAML,
// resolves variables, and submits it
func (eng *Engine) SubmitWorkflowFromYaml(yamlPath string, templateVars map[string]any) (*workflow.Workflow, error) {
	//Two step process:
	//Parse yaml with function above
	//Send it to SubmitWorkflow
	//Profit
	if wf, pe := ParseWorkflowFromYaml(yamlPath, templateVars); pe != nil {
		return nil, pe
	} else if we := eng.SubmitWorkflow(wf); we != nil {
		return nil, we
	} else {
		return wf, nil
	}
}

func updateTemplateVars(workflow Workflow, currentTaskKey string) error {
	//method:
	// -convert the workflow to a map
	// -convert the map to bytes
	// -look up the variables we need to replace
	// -do the replacements in
	// - -workflow
	// - -workflow data
	// - -task
	// - -task data
	// -marshal each thing back into its struct and save it
	// -profit
	// NB: at this point there should be nothing left that's not a runtime var
	// that is, of the form ${workflow.something.something} or ${tasks.something.something}
	// If there is we have to assume it's some other thing (like a bash var)
	// and we shouldn't mess with it
	// start by making sure everything's current
	if e := workflow.Reload(); e != nil {
		return fmt.Errorf("Unable to reload workflow before var substitution. %s", e.Error())
	}
	wm, e := getWorkflowMap(workflow)
	if e != nil {
		return fmt.Errorf("Unable to get workflow as map for var substitution. %s", e.Error())
	}
	wbytes, we := yaml.Marshal(wm)
	if we != nil {
		//CODE REMAINS SUPER BAD
		return fmt.Errorf("Unable to marshal workflow into bytes. %s. Cannot do var substitution",
			we.Error())
	}
	var matches [][]string
	for _, pair := range variableRegex.FindAllStringSubmatch(string(wbytes), -1) {
		//we only care about valid runtime variables
		if isValidRuntimeVar(pair[1]) {
			matches = append(matches, pair)
		} else {
			log.Main.Info("Ignoring non-runtime variable in workflow during var substitution",
				log.D{"variable": pair[1], "task": currentTaskKey, "workflow": workflow.GetId()})
		}
	}
	if len(matches) == 0 {
		return nil //nothing to replace!
	} else {
		log.Main.Info("Found template variables in workflow. Attempting to replace them.",
			log.D{"variables": matches, "task": currentTaskKey, "workflow": workflow.GetId()})
	}
	templateVars := map[string]any{}
	for _, match := range matches {
		varName := match[1]
		if _, has := templateVars[varName]; has {
			continue
		} else if val, e := getNestedValue(varName, wm, nil); e != nil {
			//this might be fine; we'll check below if we haven't filled in something
			//that we need to run the current task
			log.Main.Info("No value currently available for template var.",
				log.D{
					"variable": varName,
					"error":    e.Error(),
					"task":     currentTaskKey,
					"workflow": workflow.GetId()})
		} else {
			templateVars[varName] = val
		}
	}
	//we should now have a replacement map. Huzzah
	//now we do replacements on the byte map
	//and then reassemble the pieces back into a workflow and task and save them
	wbytes, re := ReplaceTemplateVarsOptimized(wbytes, templateVars)
	if re != nil {
		//We actually don't care if var substitution fails here -- it might well
		// It might be the variables aren't real, or we don't have values for them yet
		// If we were supposed to replace something and couldn't,
		// we'll catch that below
		log.Main.Info("Some template vars were not replaced in workflow. This might be fine.",
			log.D{"error": re.Error(), "task": currentTaskKey, "workflow": workflow.GetId()})
	}
	if we := yaml.Unmarshal(wbytes, &wm); we != nil {
		return fmt.Errorf("Unable to unmarshal workflow after var substitution. %s", we.Error())
	} else if newWkfl, rwe := reassembleWorkflowFromMap(workflowEngine(workflow), wm); rwe != nil {
		return rwe
	} else if tasks, e := newWkfl.WorkflowTasks(); e != nil {
		return fmt.Errorf("Unable to get workflow tasks after var substitution. %s", e.Error())
	} else {
		for _, t := range tasks {
			t.Save()
		}
		newWkfl.Save()
		//make sure that there's no variables left in the current task
		if wt, e := newWkfl.GetTask(currentTaskKey); e != nil {
			return fmt.Errorf("Unable to find task after var substitution. %s", e.Error())
		} else if tbytes, te := yaml.Marshal(wt); te != nil {
			return fmt.Errorf("Unable to marshal task after var substitution. %s", te.Error())
		} else {
			remain := []string{}
			for _, m := range variableRegex.FindAllStringSubmatch(string(tbytes), -1) {
				if isValidRuntimeVar(m[1]) {
					remain = append(remain, m[1])
				} else {
					log.Main.Info("Ignoring non-runtime variable in task after var substitution",
						log.D{"variable": m[1], "task": currentTaskKey, "workflow": workflow.GetId()})
				}
			}
			if len(remain) > 0 {
				return fmt.Errorf("Variable substitution failed for task %s. Variables %s not found.",
					currentTaskKey,
					strings.Join(remain, ","))
			}
		}
	}
	//reload the workflow again for our caller
	if e := workflow.Reload(); e != nil {
		return fmt.Errorf("Unable to reload workflow after var substitution. %s", e.Error())
	}
	return nil
}

func getWorkflowMap(workflow Workflow) (map[string]any, error) {
	//make sure the tasks are loaded
	//and that their output is loaded
	//then marshal things into maps/slices to do stuff
	tasks := map[string]map[string]any{}
	if tlist, e := workflow.WorkflowTasks(); e != nil {
		return nil, e
	} else {
		for _, t := range tlist {
			taskHolder := map[string]any{}
			d := t.GetOutput()
			if e := conv.AnyToTarget(t, &taskHolder); e != nil {
				return nil, fmt.Errorf("Unable to marshal task %s into map for var substitution. %s",
					t.Key(), e.Error())
			} else if inner, has := taskHolder["task"].(map[string]any); !has {
				return nil, fmt.Errorf("Unable to find task field in marshaled task %s for var substitution. Task holder: %v",
					t.Key(), taskHolder)
			} else {
				inner["data"] = d
				tasks[t.Key()] = inner
			}
		}
	}
	//and the workflow data
	datamap := map[string]any{}
	if me := conv.AnyToTarget(workflow.GetOutput(), &datamap); me != nil {
		return nil, fmt.Errorf("Unable to marshal workflow data into map for var substitution. %s",
			me.Error())
	}
	wkflmap := map[string]any{}
	if e := conv.AnyToTarget(workflow, &wkflmap); e != nil {
		return nil, fmt.Errorf("Unable to marshal workflow into map for var substitution. %s",
			e.Error())
	} else if inner, has := wkflmap["workflow"].(map[string]any); !has {
		return nil, fmt.Errorf("Unable to find workflow field in marshaled workflow for var substitution. Workflow map: %v",
			wkflmap)
	} else {
		wkflmap["tasks"] = tasks
		inner["data"] = datamap
		delete(wkflmap, "data")
	}
	return wkflmap, nil
}

func reassembleWorkflowFromMap(eng *Engine, wm map[string]any) (Workflow, error) {
	//this is basically the reverse of getWorkflowMap,
	//we also want to make sure to move workflow.data back to workflow output
	//and task.data back to task output
	wkfl := wkflImpl{eng: eng}
	wdata := workflow.Data{}
	wkflmap := map[string]any{}
	if inner, has := wm["workflow"]; !has {
		return nil, fmt.Errorf("Workflow field not found during var sub reassembly.")
	} else if e := conv.AnyToTarget(inner, &wkflmap); e != nil {
		return nil, fmt.Errorf("Workflow was wrong during reassembly. %s", e.Error())
	}

	if data, hasd := wkflmap["data"]; !hasd {
		return nil, fmt.Errorf("Workflow data field not found during reassembly.")
	} else if e := conv.AnyToTarget(data, &wdata.D); e != nil {
		return nil, fmt.Errorf("Workflow data %v was wrong during reassembly, %s", data, e.Error())
	} else {
		wkfl.Data = &wdata
		delete(wkflmap, "data")
		wwkfl := workflow.Workflow{}
		if e := conv.AnyToTarget(wkflmap, &wwkfl); e != nil {
			return nil, fmt.Errorf("Could not marshal map back to workflow after var subs. %s",
				e.Error())
		}
		wkfl.Wkfl = &wwkfl
	}
	tlist := map[string]map[string]any{}
	if e := conv.AnyToTarget(wm["tasks"], &tlist); e != nil {
		return nil, fmt.Errorf("Workflow tasks were wrong during reassembly. %s.",
			e.Error())
	} else {
		tasks := []WorkflowTask{}
		for _, t := range tlist {
			task := workflowTaskImpl{eng: eng}
			tm := workflow.Task{}
			tdata := workflow.Data{}
			if datamap, hasd := t["data"]; hasd {
				if e := conv.AnyToTarget(datamap, &tdata.D); e != nil {
					return nil, fmt.Errorf("Task data %v was wrong during reassembly, %s", datamap, e.Error())
				}
				task.Data = &tdata
				delete(t, "data")
			}
			if e := conv.AnyToTarget(t, &tm); e != nil {
				return nil, fmt.Errorf("Task %v was wrong during reassembly, %s", t, e.Error())
			} else {
				task.Task = &tm
			}
			tasks = append(tasks, &task)
		}
		wkfl.Tasks = tasks
	}
	return &wkfl, nil
}

func getNestedValue(varName string, data map[string]any, seen map[string]any) (any, error) {
	tokens := strings.Split(varName, ".")
	var current any = data
	for _, token := range tokens {
		m := map[string]any{}
		if e := conv.AnyToTarget(current, &m); e == nil {
			if val, has := m[token]; has {
				current = val
			} else {
				return nil, fmt.Errorf("Variable %s not found in workflow for var substitution", varName)
			}
		} else {
			return nil, fmt.Errorf("Invalid path %s in variable %s for var substitution",
				token,
				varName)
		}
	}
	//if we get to this point and current is a var, we need to recurse
	//we also need to make sure the user doesn't send us into infinite recursion
	//via bad YAML
	if seen == nil {
		seen = map[string]any{varName: nil}
	} else {
		seen[varName] = nil
	}
	if cs, is := current.(string); is {
		if m := justVariableRegex.FindAllStringSubmatch(cs, -1); len(m) > 0 {
			val := m[0][1]
			log.Main.Info("Var substitution found nested variable. Recursing.",
				log.D{"variable": varName, "currentValue": cs, "nestedVariable": val})
			if _, has := seen[val]; has {
				return nil,
					fmt.Errorf("Variable %s resolves to itself in var substitution. YAML is invalid",
						varName)
			}
			return getNestedValue(m[0][1], data, seen)
		}
	}
	return current, nil
}

func isValidRuntimeVar(varName string) bool {
	tokens := strings.Split(varName, ".")
	if len(tokens) < 2 {
		return false
	} else if _, has := validFirstTokens[tokens[0]]; !has {
		return false
	} else {
		return true
	}
}
