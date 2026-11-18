package run

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/internal/log"
	model "github.com/aifimmunology/go-workflow-service/model"

	"github.com/PaesslerAG/gval"
	"github.com/PaesslerAG/jsonpath"
)

const (
	defaultRetries     = 5
	defaultBackoff     = time.Second
	defaultHttpTimeout = time.Minute
	HTTPTaskErrorKey   = "httpTaskError"
)

var HTTPPollInterval = time.Minute

type HttpPollTaskPayload struct {
	Method  string            `json:"method" yaml:"method"`
	URL     string            `json:"url" yaml:"url"`
	Body    any               `json:"body,omitempty" yaml:"body,omitempty"`
	Headers map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Success []string          `json:"success" yaml:"success"`
	Failure []string          `json:"failure" yaml:"failure"`
	Retries int               `json:"retries" yaml:"retries"`
	// IntervalSeconds between polls; 0 means HTTPPollInterval.
	IntervalSeconds int `json:"intervalSeconds,omitempty" yaml:"intervalSeconds,omitempty"`
}

type httpTasker interface {
	GetRequest() (*http.Request, error)
	GetExpectedStatus() int
}

func (h *HttpPollTaskPayload) CanRetry() bool {
	h.Retries -= 1
	return h.Retries >= 0
}

func (h *HttpPollTaskPayload) GetExpectedStatus() int {
	return http.StatusOK
}

func (h *HttpPollTaskPayload) GetRequest() (*http.Request, error) {
	return createHttpRequest(h.Method, h.URL, h.Body, h.Headers)
}

func (h *HttpPollTaskPayload) Validate() error {
	if e := validateURL(h.URL); e != nil {
		return e
	} else if len(h.Success) == 0 {
		return fmt.Errorf("task payload has no success conditions")
	}
	if h.Retries == 0 {
		h.Retries = defaultRetries
	}
	return nil
}

type HttpTaskPayload struct {
	Method         string `json:"method" yaml:"method"`
	URL            string `json:"url" yaml:"url"`
	Body           any    `json:"body,omitempty" yaml:"body,omitempty"`
	ExpectedStatus int    `json:"expectedStatus" yaml:"expectedStatus"`
	// Retries is how many times a failed request is repeated (with backoff)
	// before the task fails. Default 0: one request, no retries.
	Retries int `json:"retries" yaml:"retries"`
	// Headers are added to the request. Values may reference service
	// secrets as $WORKFLOW_SECRET_NAME (without braces: ${...} is the YAML
	// template syntax); no other variables are expanded.
	Headers map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
}

func (h *HttpTaskPayload) CanRetry(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	default:
		//context has not expired. Boogie on down
	}
	h.Retries -= 1
	return h.Retries >= 0
}

func (h *HttpTaskPayload) GetExpectedStatus() int {
	if h.ExpectedStatus == 0 {
		return http.StatusOK
	}
	return h.ExpectedStatus
}

func (h *HttpTaskPayload) GetRequest() (*http.Request, error) {
	return createHttpRequest(h.Method, h.URL, h.Body, h.Headers)
}

func (h *HttpTaskPayload) Validate() error {
	// no default for Retries: an HTTP task does not retry unless it says to
	return validateURL(h.URL)
}

type httpPollerTaskRunner struct {
	task WorkflowTask
}

func (h *httpPollerTaskRunner) Logs() ([]string, error) {
	if h.task == nil {
		return nil, fmt.Errorf("task was not set, cannot get logs")
	} else {
		logs := []string{}
		pl := HttpTaskPayload{}
		if e := h.task.LoadConfig(&pl); e == nil {
			logs = append(logs, fmt.Sprintf("Poll URL: %s", pl.URL))
		}
		output := h.task.GetOutput()
		if e, has := output[HTTPTaskErrorKey]; has {
			if em, is := e.(map[string]any); is {
				output = em
			}
		}
		for k, v := range output {
			logs = append(logs, fmt.Sprintf("%s: %v", k, v))
		}
		for _, m := range h.task.GetMessages() {
			logs = append(logs, fmt.Sprintf("%s: %s",
				m.Timestamp.Format(time.RFC3339),
				m.Message))
		}
		return logs, nil
	}
}

func (h *httpPollerTaskRunner) Monitor(w Workflow) error {
	//monitoring == running
	return h.Run(w)
}

// HTTP POLLER
func (h *httpPollerTaskRunner) Name() string {
	return string(model.HTTPPollerExecutor)
}

func (httpPollerTaskRunner) CanRetry() bool {
	//There is no point in retrying a poll task individually
	//Either the poll failed for cause or something else went wrong
	return false
}

func (httpPollerTaskRunner) ExpectedRuntime() time.Duration {
	//If you dunnae tell me how long, I'll guess it's gonna be long
	return time.Duration(30) * time.Minute
}

func (h *httpPollerTaskRunner) Run(w Workflow) error {
	if h.task == nil {
		//CODE IS BAD FIX CODE
		return fmt.Errorf("%s task was not set. Cannot run", h.Name())
	}
	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(h.task.Timeout())*time.Minute)
	defer cancel()
	pl := HttpPollTaskPayload{}
	if e := h.task.LoadConfig(&pl); e != nil {
		return e
	} else if ve := pl.Validate(); ve != nil {
		return ve
	}
	warnedFails := false
	warnedSuccesses := false
	for {
		if IsCanceled(w) {
			log.Main.Info("HTTP Polling task stopped: its workflow was canceled",
				log.D{"task": h.task.Key(), "workflow": w.GetId()})
			return Permanent(fmt.Errorf("task %s stopped: its workflow was canceled", h.task.Key()))
		}
		select {
		case <-ctx.Done():
			log.Main.Info("HTTP Polling task timed out. Returning failure",
				log.D{"task": h.task.Key(), "workflow": w.GetId(), "timeout": h.task.Timeout()})
			return fmt.Errorf("task %s timed out after %d minutes",
				h.task.Key(),
				h.task.Timeout())
		default:
			//Go on with thyself
		}
		if dm, he := doHttpTaskRequest(&pl, h.task, w); he != nil {
			if pl.CanRetry() {
				log.Main.Info("HTTP Polling request returned error. Will retry",
					log.D{"error": he.Error(), "task": h.task.Key(), "workflow": w.GetId()})
			} else {
				log.Main.Info("HTTP Polling request returned error can no longer retry. Failing task",
					log.D{"error": he.Error(), "task": h.task.Key(), "workflow": w.GetId()})
				return he
			}
		} else {
			for _, c := range pl.Success {
				if r, e := evalJsonPathString(c, dm); e != nil {
					//WORKFLOW IS MISCONFIGURED. YOU SUCK
					log.Main.Warning("Unable to evaluate success condition for poll task!",
						log.D{"error": e.Error(), "task": h.task.Key(), "workflow": w.GetId()})
					if !warnedSuccesses {
						h.task.SetMessage(fmt.Sprintf("Unable to evaluate success condition %s. %s",
							c,
							e.Error()))
						warnedSuccesses = true
					} else {
						//Fail twice and we assume this will never work
						h.task.SetOutput(dm)
						return fmt.Errorf("Evaluation of poll task %s for task %s failed. %s",
							c,
							h.task.Key(),
							e.Error())
					}
				} else if r {
					//HUZZAH!
					log.Main.Info("HTTP Poll task condition evaluated to true. Task succeeded",
						log.D{"condition": c, "task": h.task.Key(), "workflow": w.GetId()})
					h.task.SetMessage(fmt.Sprintf("HTTP Poll task condition %s evaluated to true",
						c))
					return nil
				}
			}
			for _, c := range pl.Failure {
				if r, e := evalFailureCondition(c, dm); e != nil {
					//WORKFLOW IS MISCONFIGURED. YOU SUCK AGAIN
					log.Main.Warning("Unable to evaluate failure condition for poll task!",
						log.D{"error": e.Error(), "task": h.task.Key(), "workflow": w.GetId()})
					if !warnedFails {
						h.task.SetMessage(fmt.Sprintf("Unable to evaluate failure condition %s. %s",
							c,
							e.Error()))
						warnedFails = true
					} else {
						//as above
						h.task.SetOutput(dm)
						return fmt.Errorf("Evaluation of poll task %s for task %s failed. %s",
							h.task.Key(),
							c,
							e.Error())
					}
				} else if r {
					//OH NO!
					log.Main.Info("HTTP Poll task condition evaluated to true. Task failed",
						log.D{"condition": c, "task": h.task.Key(), "workflow": w.GetId()})
					return fmt.Errorf("task %s ended with failure condition. %s evaluated to true",
						h.task.Key(),
						c)
				}
			}
			log.Main.Info("HTTP Poll Workflow task heartbeat",
				log.D{"task": h.task.Key(), "workflow": w.GetId()})
		}
		interval := HTTPPollInterval
		if pl.IntervalSeconds > 0 {
			interval = time.Duration(pl.IntervalSeconds) * time.Second
		}
		time.Sleep(interval)
	}
}

func (h *httpPollerTaskRunner) SetTask(t WorkflowTask) {
	h.task = t
}

type httpTaskRunner struct {
	task WorkflowTask
}

func (h *httpTaskRunner) Logs() ([]string, error) {
	if h.task == nil {
		return nil, fmt.Errorf("task was not set, cannot get logs")
	} else {
		logs := []string{}
		pl := HttpTaskPayload{}
		if e := h.task.LoadConfig(&pl); e == nil {
			logs = append(logs, fmt.Sprintf("Task HTTP call to %s", pl.URL))
		}
		output := h.task.GetOutput()
		if e, has := output[HTTPTaskErrorKey]; has {
			if em, is := e.(map[string]any); is {
				output = em
			}
		}
		for k, v := range output {
			logs = append(logs, fmt.Sprintf("%s: %v", k, v))
		}
		for _, m := range h.task.GetMessages() {
			logs = append(logs, fmt.Sprintf("%s: %s",
				m.Timestamp.Format(time.RFC3339),
				m.Message))
		}
		return logs, nil
	}
}

func (h *httpTaskRunner) Monitor(w Workflow) error {
	//NB: An HTTP Task should just, you know, make a request
	//The only (reasonable) way we could ask to monitor it is if it were running
	//And then, like, the service went away while in the middle of an http call
	//In that case, we just run it again.
	return h.Run(w)
}

// HTTP
func (h *httpTaskRunner) Name() string {
	return string(model.HTTPExecutor)
}

func (httpTaskRunner) CanRetry() bool {
	// An HTTP task makes one request unless it asks for more, either with the
	// payload's `retries` (which repeat the request inside one attempt) or a
	// `retry` policy on the task (which repeats the whole task).
	return false
}

func (httpTaskRunner) ExpectedRuntime() time.Duration {
	//If you dunnae tell me how long, I'll guess it's gonna be short
	return time.Minute
}

func (h *httpTaskRunner) Run(w Workflow) error {
	if h.task == nil {
		//CODE IS BAD FIX CODE
		return fmt.Errorf("%s task was not set. Cannot run", h.Name())
	}

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(h.task.Timeout())*time.Minute)
	defer cancel()
	pl := HttpTaskPayload{}
	if e := h.task.LoadConfig(&pl); e != nil {
		return Permanent(e)
	} else if ve := pl.Validate(); ve != nil {
		return Permanent(ve)
	}
	bf := defaultBackoff
	backoff := func() {
		time.Sleep(bf)
		bf *= 2
	}
	for {
		if data, re := doHttpTaskRequest(&pl, h.task, w); re != nil {
			if pl.CanRetry(ctx) {
				log.Main.Info("HTTP Task failed with error. Backing off and retrying",
					log.D{"error": re.Error(), "task": h.task.Key()})
				h.task.SetMessage(fmt.Sprintf("HTTP Task request to %s failed. %s. Retrying",
					pl.URL,
					re.Error()))
				backoff()
				continue
			} else {
				log.Main.Info("HTTP Task failed with error. Cannot retry, returning failure",
					log.D{"error": re.Error(), "task": h.task.Key()})
				if data != nil {
					h.task.SetOutput(data)
				}
				return re
			}
		} else {
			h.task.SetOutput(data)
			log.Main.Info("HTTP task completed successfully",
				log.D{"task": h.task.Key(), "workflow": w.GetId()})
			return nil
		}
	}
}

func (h *httpTaskRunner) SetTask(t WorkflowTask) {
	h.task = t
}

func createHttpRequest(method, url string, body any, headers map[string]string) (*http.Request, error) {
	if method == "" {
		method = http.MethodGet
	}
	var brc io.Reader
	if body != nil {
		if b, e := json.Marshal(body); e != nil {
			return nil, fmt.Errorf("unable to marshal payload %v into bytes. %s",
				body,
				e.Error())
		} else {
			brc = bytes.NewBuffer(b)
		}
	}
	req, err := http.NewRequest(method, url, brc)
	if err != nil {
		return nil, err
	}
	if brc != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, os.Expand(v, secretVar))
	}
	return req, nil
}

// secretVar only resolves WORKFLOW_SECRET_* so that workflow authors cannot
// read arbitrary environment variables of the service.
func secretVar(name string) string {
	if strings.HasPrefix(name, "WORKFLOW_SECRET_") {
		return os.Getenv(name)
	}
	return ""
}

func doHttpTaskRequest(tskr httpTasker, t WorkflowTask, w Workflow) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultHttpTimeout)
	defer cancel()

	req, re := tskr.GetRequest()
	if re != nil {
		return nil, re
	}
	req = req.WithContext(ctx)
	req.Header.Set(WorkflowHeaderFlag, w.GetId())
	req.Header.Set(TaskHeaderFlag, t.GetId())
	cl := &http.Client{CheckRedirect: checkRedirect}

	if resp, re := cl.Do(req); re != nil {
		return nil, fmt.Errorf("request to %s failed. %s",
			req.URL.String(),
			re.Error())
	} else {
		var respErr error
		if resp.StatusCode != tskr.GetExpectedStatus() {
			respErr = fmt.Errorf("response to %s was %s (%d) (expected %d)",
				req.URL.String(),
				resp.Status,
				resp.StatusCode,
				tskr.GetExpectedStatus())
		}

		defer resp.Body.Close()
		body := map[string]any{}
		if resp.ContentLength == 0 {
			return body, respErr
		}
		if bb, be := io.ReadAll(resp.Body); be != nil {
			return nil, fmt.Errorf("unable to read response body bytes from call to %s. %s",
				resp.Request.URL.String(),
				be.Error())
		} else {
			if je := json.Unmarshal(bb, &body); je != nil {
				log.Main.Info("Unable to unmarshal response body bytes. Returning string response",
					log.D{"response": string(bb), "error": je.Error()})
				return map[string]any{
					HTTPTaskErrorKey: map[string]any{
						"Message": string(bb)}}, respErr
			} else {
				if respErr != nil {
					log.Main.Info("HTTP Task request returned non-expected status, logging data as errors",
						log.D{"error": respErr.Error(), "data": body})
					return map[string]any{HTTPTaskErrorKey: body}, respErr
				}
				return body, nil
			}
		}
	}
}

func evalJsonPathString(exprStr string, data map[string]any) (bool, error) {
	evaluator := gval.Full(jsonpath.PlaceholderExtension())

	if expr, ee := evaluator.NewEvaluable(exprStr); ee != nil {
		return false, fmt.Errorf("expression %s failed to parse. %s",
			exprStr,
			ee.Error())
	} else if result, re := expr(context.Background(), data); re != nil {
		log.Main.Info("HTTPPolling Workflow task: No data in response for json path evaluation.",
			log.D{"error": re.Error(),
				"expression": exprStr})
		return false, re
	} else if br, is := result.(bool); is {
		return br, nil
	} else {
		return false, fmt.Errorf("cannot cast expression %s result %T to bool, cannot evaluate",
			exprStr,
			result)
	}
}

// evalFailureCondition is evalJsonPathString for a poller's failure
// conditions. A failure condition names a field that only a failed response
// has (e.g. $.error == true), so a response without the field means "not
// failed" and not "the condition is broken".
func evalFailureCondition(expr string, data map[string]any) (bool, error) {
	r, e := evalJsonPathString(expr, data)
	if e != nil && strings.Contains(e.Error(), "unknown key") {
		return false, nil
	}
	return r, e
}

func validateURL(u string) error {
	if u == "" {
		return fmt.Errorf("URL cannot be empty")
	}
	parsed, e := url.Parse(u)
	if e != nil {
		return fmt.Errorf("failed to parse %s as a URL. %s", u, e.Error())
	}
	switch {
	case parsed.Scheme == "":
		return fmt.Errorf("URL %s is missing scheme (http/https)", u)
	case parsed.Scheme != "http" && parsed.Scheme != "https":
		return fmt.Errorf("URL %s must use http or https", u)
	case parsed.Host == "":
		return fmt.Errorf("URL %s is missing host", u)
	}
	return checkHostAllowed(parsed.Hostname())
}

// AllowedHostsEnv names the operator's allowlist of hosts HTTP tasks may call.
const AllowedHostsEnv = "WORKFLOW_HTTP_ALLOWED_HOSTS"

// checkHostAllowed enforces WORKFLOW_HTTP_ALLOWED_HOSTS: a comma-separated list
// of hostnames HTTP tasks may call, or "*" to allow any host. Left unset (or
// empty) the service makes no outbound HTTP requests at all, so that nobody who
// can create a workflow can make this service issue requests on its network
// (SSRF) unless the operator has chosen to allow it.
func checkHostAllowed(host string) error {
	list := strings.TrimSpace(os.Getenv(AllowedHostsEnv))
	if list == "" {
		return fmt.Errorf("HTTP request to %s blocked: %s is not set, and this service makes no "+
			"outbound HTTP requests until the operator sets it to a comma-separated list of "+
			"allowed hosts (or * to allow any host)", host, AllowedHostsEnv)
	}
	for _, h := range strings.Split(list, ",") {
		if h = strings.TrimSpace(h); h == "*" || strings.EqualFold(h, host) {
			return nil
		}
	}
	return fmt.Errorf("HTTP request to %s blocked: host is not in %s", host, AllowedHostsEnv)
}

// checkRedirect applies the allowlist to every redirect, so an allowed host
// cannot bounce a request to one that is not.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("stopped after %d redirects", len(via))
	}
	return checkHostAllowed(req.URL.Hostname())
}
