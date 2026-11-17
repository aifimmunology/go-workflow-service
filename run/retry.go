package run

import (
	"errors"

	"github.com/aifimmunology/go-workflow-service/model"
)

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marks an error a task runner returns as not worth retrying: the
// same input will fail the same way (a bad payload, an unknown template, a 4xx
// response). The engine fails the task at once instead of using up attempts.
func Permanent(err error) error {
	if err == nil || IsPermanent(err) {
		return err
	}
	return permanentError{err}
}

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// policyFor is the retry policy in force for a task: its own, if it set one,
// else a default taken from its runner.
func policyFor(task WorkflowTask, r TaskRunner) model.RetryPolicy {
	if p := task.RetryPolicy(); p != nil {
		return *p
	}
	if r.CanRetry() {
		return model.DefaultRetry
	}
	return model.RetryPolicy{MaxAttempts: 1}
}
