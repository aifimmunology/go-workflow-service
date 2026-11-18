package run

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	model "github.com/aifimmunology/go-workflow-service/model"
	"github.com/google/uuid"
)

const (
	httpTaskKey       = "HTTP Task"
	httpPollerTaskKey = "HTTP Poller Task"

	httpTestDataKey  = "http_test_data"
	testHttpResponse = "STOAT"
)

var testResponseData = map[string]any{
	"result": "success",
	"data":   "test data"}

var testErrorResponse = map[string]any{
	"error": "internal server error"}

var serverState *mockServerState

type mockResponse struct {
	statusCode int
	body       string
}

// Mock server state for testing polling
type mockServerState struct {
	callCount int
	responses []mockResponse
}

type taskTuple struct {
	key    string
	status model.Status
}

func TestHTTPPollerTaskRunner_DirectUnit_Failure(t *testing.T) {

	// Set shorter poll interval for testing
	originalInterval := HTTPPollInterval
	HTTPPollInterval = 100 * time.Millisecond
	defer func() { HTTPPollInterval = originalInterval }()

	// Create a polling server that returns failure condition
	server := createPollingFailureServer()
	defer server.Close()

	// Create task payload with failure condition that will be met
	payload := HttpPollTaskPayload{
		Method:  http.MethodGet,
		URL:     server.URL,
		Success: []string{"$.complete == true"},
		Failure: []string{"$.error == true"}, // This will match immediately
		Retries: 10,
	}

	// Create mock task and workflow
	task := model.Task{
		Key:      httpPollerTaskKey,
		Payload:  payload,
		Executor: model.HTTPPollerExecutor,
	}

	submitAndValidate(t,
		&model.Workflow{
			Name:  "HTTP Poller Failure",
			Class: workflowTestingClass,
			Tasks: []model.Task{
				task,
			},
		},
		model.StatusHardFailed,
		[]taskTuple{
			{key: httpPollerTaskKey, status: model.StatusHardFailed}})
}

func TestHTTPPollerTaskRunner_DirectUnit_Success(t *testing.T) {

	// Set shorter poll interval for testing
	originalInterval := HTTPPollInterval
	HTTPPollInterval = 100 * time.Millisecond
	defer func() { HTTPPollInterval = originalInterval }()

	// Create a polling server that transitions from incomplete to complete
	server := createPollingServer()
	defer server.Close()

	// Create task payload with success condition
	payload := HttpPollTaskPayload{
		Method:  http.MethodGet,
		URL:     server.URL,
		Success: []string{"$.complete == true"}, // JSONPath expression
		Failure: []string{"$.error == true"},
		Retries: 10,
	}

	// Create mock task and workflow with short timeout
	task := model.Task{
		Key:      httpPollerTaskKey,
		Payload:  payload,
		Executor: model.HTTPPollerExecutor,
	}

	submitAndValidate(t,
		&model.Workflow{
			Name:  "HTTP Poller Success",
			Class: workflowTestingClass,
			Tasks: []model.Task{
				task,
			},
		},
		model.StatusSucceeded,
		[]taskTuple{
			{key: httpPollerTaskKey, status: model.StatusSucceeded}})
}

func TestHTTPPollerTaskRunner_Integration_StatusTransition(t *testing.T) {

	// Set shorter poll interval for testing
	originalInterval := HTTPPollInterval
	HTTPPollInterval = 200 * time.Millisecond
	defer func() { HTTPPollInterval = originalInterval }()

	// Create a polling server that transitions from incomplete to complete
	server := createPollingServer()
	defer server.Close()

	// Create task payload with success condition
	payload := HttpPollTaskPayload{
		Method:  http.MethodGet,
		URL:     server.URL,
		Success: []string{"$.complete == true"}, // JSONPath expression
		Failure: []string{"$.error == true"},
		Retries: 10,
	}

	// Create workflow with HTTP poller task
	workflow := model.Workflow{
		Name:  "HTTP Poller Status Transition Test",
		Class: workflowTestingClass,
		Tasks: []model.Task{
			{
				Key:            httpPollerTaskKey,
				Executor:       model.HTTPPollerExecutor,
				Payload:        payload,
				TimeoutMinutes: 2, // Allow enough time for polling
			},
		},
	}

	// Submit workflow
	if e := testEng.SubmitWorkflow(&workflow); e != nil {
		t.Error(e)
		return
	}

	// Wait for workflow to complete (should succeed after a few polls)
	waitForWorkflow(t, workflow.Id)

	// Load the completed workflow and verify task results
	if loaded, e := testEng.loadWorkflow(workflow.Id); e != nil {
		t.Error(e)
	} else if tasks, te := getWorkflowTasks(loaded, false); te != nil {
		t.Error(te)
	} else {
		// Verify the HTTP poller task succeeded
		if task, exists := tasks[httpPollerTaskKey]; !exists {
			t.Errorf("Task %s should exist", httpPollerTaskKey)
		} else if task.GetStatus() != model.StatusSucceeded {
			t.Errorf("Task %s should have succeeded, but status was %s. Message: %s",
				httpPollerTaskKey, task.GetStatus(), task.GetMessage())
		}

		// Verify server was called multiple times (polling occurred)
		if serverState.callCount < 2 {
			t.Errorf("Expected server to be called multiple times for polling, but only called %d times", serverState.callCount)
		}
	}
}

func TestHTTPTaskPayload_CanRetry(t *testing.T) {
	payload := HttpTaskPayload{
		URL:     "http://example.com",
		Retries: 3,
	}

	// Create context with timeout
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Should be able to retry initially
	if !payload.CanRetry(ctx) {
		t.Error("Should be able to retry initially")
	}

	// Exhaust retries
	for payload.Retries > 0 {
		if !payload.CanRetry(ctx) {
			break
		}
	}

	// Should not be able to retry when exhausted
	if payload.CanRetry(ctx) {
		t.Error("Should not be able to retry when retries exhausted")
	}

	// Test with cancelled context
	cancelledCtx, cancelFunc := context.WithCancel(context.Background())
	cancelFunc() // Cancel immediately

	payload.Retries = 5 // Reset retries
	if payload.CanRetry(cancelledCtx) {
		t.Error("Should not be able to retry with cancelled context")
	}
}

func TestHTTPTaskRunner_DirectUnit_Failure(t *testing.T) {

	// Create a test server that returns error
	server := createErrorServer()
	defer server.Close()

	// Create task payload expecting success but server returns error
	payload := HttpTaskPayload{
		Method:         http.MethodGet,
		URL:            server.URL,
		ExpectedStatus: http.StatusOK, // Expect 200 but server returns 500
		Retries:        1,             // Low retries for faster test
	}

	// Create mock task and workflow
	task := model.Task{
		Key:      httpTaskKey,
		Payload:  payload,
		Executor: model.HTTPExecutor}
	wkfl := &model.Workflow{
		Name:  "HTTP Failure",
		Class: workflowTestingClass,
		Tasks: []model.Task{
			task,
		}}
	submitAndValidate(t,
		wkfl,
		model.StatusHardFailed,
		[]taskTuple{
			{
				key:    httpTaskKey,
				status: model.StatusHardFailed}})
	validateOutput(t, wkfl,
		map[string]any{
			HTTPTaskErrorKey: testErrorResponse})
}

// Test the HTTP task runner directly with mocked dependencies
func TestHTTPTaskRunner_DirectUnit_Success(t *testing.T) {

	// Create a test server that returns success
	server := createSuccessServer()
	defer server.Close()

	// Create task payload
	payload := HttpTaskPayload{
		Method:         http.MethodGet,
		URL:            server.URL,
		ExpectedStatus: http.StatusOK,
		Retries:        1,
	}

	// Create mock task and workflow
	task := model.Task{
		Key:      httpTaskKey,
		Executor: model.HTTPExecutor,
		Payload:  payload,
	}

	workflow := &model.Workflow{
		Name:  "HTTP Success",
		Class: workflowTestingClass,
		Tasks: []model.Task{
			task,
		},
	}
	submitAndValidate(t,
		workflow,
		model.StatusSucceeded,
		[]taskTuple{
			{key: httpTaskKey, status: model.StatusSucceeded}})
	validateOutput(t,
		workflow,
		map[string]any{
			httpTestDataKey: testHttpResponse,
			"result":        "success",
			"data":          "test data"})

	// Verify workflow output contains expected data
	loaded, e := testEng.loadWorkflow(workflow.Id)
	if e != nil {
		t.Error(e)
	} else if output, exists := testEng.NewRunWorkflow(loaded).GetOutput()[httpTestDataKey]; !exists {
		t.Errorf("Expected output key %s not found", httpTestDataKey)
	} else if output != testHttpResponse {
		t.Errorf("Expected output %s, but found %s", testResponseData, output)
	}
}

func TestHTTPTaskRunner_PayloadValidation(t *testing.T) {
	// Test invalid payload with nil request
	invalidPayload := HttpTaskPayload{
		ExpectedStatus: http.StatusOK,
		Retries:        3,
	}

	if e := invalidPayload.Validate(); e == nil {
		t.Error("Invalid payload with nil request should return validation error")
	}

	// Test payload with nil URL
	invalidURLPayload := HttpTaskPayload{
		URL:            "", // Empty URL
		ExpectedStatus: http.StatusOK,
		Retries:        3,
	}

	if e := invalidURLPayload.Validate(); e == nil {
		t.Error("Invalid payload with nil URL should return validation error")
	}

	// Test valid payload
	validPayload := HttpTaskPayload{
		URL:            "http://example.com",
		ExpectedStatus: http.StatusOK,
		Retries:        0, // no retries by default
	}

	if e := validPayload.Validate(); e != nil {
		t.Errorf("Valid payload should not return error: %v", e)
	}

	if validPayload.Retries != 0 {
		t.Errorf("an HTTP task must not get retries it did not ask for, got %d", validPayload.Retries)
	}

	runner := &httpPollerTaskRunner{}

	// Verify runner name
	if name := runner.Name(); name != string(model.HTTPPollerExecutor) {
		t.Errorf("Expected runner name %s, got %s", model.HTTPPollerExecutor, name)
	}

	// Test invalid payload with nil request
	invalidPollPayload := HttpPollTaskPayload{
		Success: []string{"$.complete == true"},
		Retries: 3,
	}

	if e := invalidPollPayload.Validate(); e == nil {
		t.Error("Invalid payload with nil request should return validation error")
	}

	// Test payload with no success conditions
	noSuccessPayload := HttpPollTaskPayload{
		URL:     "http://example.com",
		Success: []string{}, // Empty success conditions
		Retries: 3,
	}

	if e := noSuccessPayload.Validate(); e == nil {
		t.Error("Payload with no success conditions should return validation error")
	} else if !strings.Contains(e.Error(), "no success conditions") {
		t.Errorf("Validation error should mention no success conditions, got: %s", e.Error())
	}

	// Test valid payload
	validPollPayload := HttpPollTaskPayload{
		URL:     "http://example.com",
		Success: []string{"$.complete == true"},
		Failure: []string{"$.error == true"},
		Retries: 0, // Should be set to default
	}

	if e := validPollPayload.Validate(); e != nil {
		t.Errorf("Valid payload should not return error: %v", e)
	}

	if validPollPayload.Retries != defaultRetries {
		t.Errorf("Retries should be set to default %d, got %d", defaultRetries, validPollPayload.Retries)
	}

	// Test CanRetry method
	if !validPollPayload.CanRetry() {
		t.Error("Should be able to retry with retries > 0")
	}

	// Exhaust retries
	for validPollPayload.Retries > 0 {
		validPollPayload.CanRetry()
	}

	if validPollPayload.CanRetry() {
		t.Error("Should not be able to retry when retries exhausted")
	}
}

func TestJSONPathEvaluation(t *testing.T) {
	// Test the evalJsonPathString function used by the poller
	testData := map[string]any{
		"status":   "completed",
		"complete": true,
		"error":    false,
		"nested": map[string]interface{}{
			"value": "test",
		},
	}

	// Test successful boolean evaluation
	if result, e := evalJsonPathString("$.complete == true", testData); e != nil {
		t.Errorf("JSONPath evaluation failed: %v", e)
	} else if !result {
		t.Error("Expected JSONPath '$.complete == true' to evaluate to true")
	}

	// Test failing boolean evaluation
	if result, e := evalJsonPathString("$.error == true", testData); e != nil {
		t.Errorf("JSONPath evaluation failed: %v", e)
	} else if result {
		t.Error("Expected JSONPath '$.error == true' to evaluate to false")
	}

	// Test string comparison
	if result, e := evalJsonPathString("$.status == \"completed\"", testData); e != nil {
		t.Errorf("JSONPath evaluation failed: %v", e)
	} else if !result {
		t.Error("Expected JSONPath '$.status == \"completed\"' to evaluate to true")
	}

	// Test invalid expression
	if _, e := evalJsonPathString("$.invalid.expression[", testData); e == nil {
		t.Error("Invalid JSONPath expression should return error")
	}

	// Test non-existent field
	if _, e := evalJsonPathString("$.nonexistent == true", testData); e == nil {
		t.Error("JSONPath evaluation of nonexistent variable should have produced an error")
	}
	// Test non-boolean result
	if _, e := evalJsonPathString("$.status", testData); e == nil {
		t.Error("Non-boolean JSONPath result should return error")
	} else if !strings.Contains(e.Error(), "cannot cast") {
		t.Errorf("Error should mention casting issue, got: %s", e.Error())
	}
}

func createErrorServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(testErrorResponse)
	}))
}

func createPollingFailureServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status": "failed", "complete": false, "error": true}`))
	}))
}

func createPollingServer() *httptest.Server {
	serverState = &mockServerState{
		callCount: 0,
		responses: []mockResponse{
			{statusCode: http.StatusOK, body: `{"status": "in_progress", "complete": false}`},
			{statusCode: http.StatusOK, body: `{"status": "in_progress", "complete": false}`},
			{statusCode: http.StatusOK, body: `{"status": "completed", "complete": true}`},
		},
	}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serverState.callCount >= len(serverState.responses) {
			// Keep returning the last response
			response := serverState.responses[len(serverState.responses)-1]
			w.WriteHeader(response.statusCode)
			w.Write([]byte(response.body))
			return
		}

		response := serverState.responses[serverState.callCount]
		serverState.callCount++

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.statusCode)
		w.Write([]byte(response.body))
	}))
}

// Create test HTTP servers that don't require authentication
func createSuccessServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wkfl, e := WorkflowForRequest(r)
		if e != nil {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, "WORKFLOW ERROR: %s", e.Error())
			return
		}
		wkfl.SetOutput(model.DataMap{
			httpTestDataKey: testHttpResponse,
		})
		task, e := TaskForRequest(r)
		if e != nil {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, "TASK ERROR: %s", e.Error())
			return
		}
		task.SetOutput(model.DataMap{
			httpTestDataKey: testHttpResponse,
		})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(testResponseData)
	}))
}

func submitAndValidate(t *testing.T,
	workflow *model.Workflow,
	expectedStatus model.Status,
	expectedTasks []taskTuple) {
	if e := testEng.SubmitWorkflow(workflow); e != nil {
		t.Error(e)
		return
	}
	waitForWorkflow(t, workflow.Id)

	// Load the completed workflow and verify task results
	if loaded, e := testEng.loadWorkflow(workflow.Id); e != nil {
		t.Error(e)
	} else if loaded.Status != expectedStatus {
		t.Errorf("Expected workflow status %s, but found %s",
			expectedStatus, loaded.Status)
	} else if tasks, te := getWorkflowTasks(loaded, false); te != nil {
		t.Error(te)
	} else {
		if len(tasks) != len(expectedTasks) {
			t.Errorf("Expected %d tasks, but found %d", len(expectedTasks), len(tasks))
		}

		for _, expected := range expectedTasks {
			taskKey := expected.key
			expectedStatus := expected.status

			if task, exists := tasks[taskKey]; !exists {
				t.Errorf("Task %s should exist", taskKey)
			} else if task.GetStatus() != expectedStatus {
				t.Errorf("Task %s should have status %s, but was %s. Message: %s",
					taskKey, expectedStatus, task.GetStatus(), task.GetMessage())
			}
		}
	}
}

func validateOutput(
	t *testing.T,
	workflow *model.Workflow,
	expectedKeys map[string]any) {
	if tasks, e := getWorkflowTasks(workflow, false); e != nil {
		t.Error(e)
	} else if task, exists := tasks[httpTaskKey]; !exists {
		t.Errorf("Task %s should exist in workflow %s", httpTaskKey, workflow.Name)
	} else {
		// Verify task output contains expected data
		for key, val := range expectedKeys {
			if output, exists := task.GetOutput()[key]; !exists {
				t.Errorf("Expected output key %s not found in task %s", key, httpTaskKey)
			} else if !reflect.DeepEqual(output, val) {
				t.Errorf("Expected output %v, but found %v in task %s",
					val, output, httpTaskKey)
			}
		}
	}
}

// the headers the HTTP runner sends identify the calling workflow and task
func WorkflowForRequest(r *http.Request) (Workflow, error) {
	id, err := uuid.Parse(r.Header.Get(WorkflowHeaderFlag))
	if err != nil {
		return nil, err
	}
	return testEng.GetWorkflow(id)
}

func TaskForRequest(r *http.Request) (WorkflowTask, error) {
	id, err := uuid.Parse(r.Header.Get(TaskHeaderFlag))
	if err != nil {
		return nil, err
	}
	t, err := testEng.loadTask(id)
	if err != nil {
		return nil, err
	}
	return testEng.NewWorkflowTask(t), nil
}

// An HTTP task makes one request unless it asks for more.
func TestHTTPTaskDoesNotRetryByDefault(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	submitAndValidate(t, &model.Workflow{Name: "HTTP No Retry", Class: workflowTestingClass,
		Tasks: []model.Task{{Key: httpTaskKey, Executor: model.HTTPExecutor,
			Payload: HttpTaskPayload{URL: server.URL, ExpectedStatus: http.StatusOK}}}},
		model.StatusHardFailed,
		[]taskTuple{{key: httpTaskKey, status: model.StatusHardFailed}})
	time.Sleep(200 * time.Millisecond)
	if n := requests.Load(); n != 1 {
		t.Errorf("%d requests, want exactly 1 (no retries unless asked)", n)
	}
}

func TestHTTPTaskRetriesWhenAsked(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	submitAndValidate(t, &model.Workflow{Name: "HTTP With Retry", Class: workflowTestingClass,
		Tasks: []model.Task{{Key: httpTaskKey, Executor: model.HTTPExecutor,
			Payload: HttpTaskPayload{URL: server.URL, ExpectedStatus: http.StatusOK, Retries: 1}}}},
		model.StatusSucceeded,
		[]taskTuple{{key: httpTaskKey, status: model.StatusSucceeded}})
	if n := requests.Load(); n != 2 {
		t.Errorf("%d requests, want 2 (one failure, one retry)", n)
	}
}
