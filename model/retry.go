package model

import (
	"time"

	"github.com/aifimmunology/go-interlocutor"
)

// RetryPolicy says how the engine retries a task that fails. Retries are
// per task: the engine never re-runs a whole workflow on its own (use the
// resume and reset operations for that).
//
// A task that sets no Retry gets its runner's default: a few attempts with
// backoff for runners that can be retried safely, a single attempt for the
// rest (Argo, which retries inside the cluster, among them). A policy set on
// the task replaces the default entirely, so `retry: {maxAttempts: 1}`
// switches retrying off.
//
// Errors a runner reports as permanent (a bad payload, an unknown template, a
// 4xx response) are never retried, whatever the policy says.
type RetryPolicy struct {
	// MaxAttempts is the total number of tries, the first included. 1 means
	// no retries.
	MaxAttempts int `json:"maxAttempts" bson:"maxAttempts" yaml:"maxAttempts"`
	// BackoffSeconds is the wait before the first retry (default 5).
	BackoffSeconds int `json:"backoffSeconds,omitempty" bson:"backoffSeconds,omitempty" yaml:"backoffSeconds,omitempty"`
	// Factor multiplies the wait after each retry (default 2).
	Factor float64 `json:"factor,omitempty" bson:"factor,omitempty" yaml:"factor,omitempty"`
	// MaxBackoffSeconds caps the wait (default 300).
	MaxBackoffSeconds int `json:"maxBackoffSeconds,omitempty" bson:"maxBackoffSeconds,omitempty" yaml:"maxBackoffSeconds,omitempty"`
}

// DefaultRetry is what a retryable runner gets when the task sets no policy.
var DefaultRetry = RetryPolicy{MaxAttempts: 3, BackoffSeconds: 5, Factor: 2, MaxBackoffSeconds: 60}

// Validate rejects nonsense; zero fields mean "use the default".
func (p *RetryPolicy) Validate() error {
	switch {
	case p.MaxAttempts < 1:
		return interlocutor.ValidationFailed("retry.maxAttempts must be at least 1 (1 means no retries)")
	case p.MaxAttempts > 20:
		return interlocutor.ValidationFailed("retry.maxAttempts must be at most 20")
	case p.BackoffSeconds < 0 || p.MaxBackoffSeconds < 0 || p.Factor < 0:
		return interlocutor.ValidationFailed("retry backoff values cannot be negative")
	}
	return nil
}

// Delay is how long to wait after the given failed attempt (1-based) before
// the next one.
func (p RetryPolicy) Delay(failedAttempt int) time.Duration {
	base, factor, max := p.BackoffSeconds, p.Factor, p.MaxBackoffSeconds
	if base == 0 {
		base = 5
	}
	if factor == 0 {
		factor = 2
	}
	if max == 0 {
		max = 300
	}
	d := time.Duration(base) * time.Second
	limit := time.Duration(max) * time.Second
	for i := 1; i < failedAttempt && d < limit; i++ {
		d = time.Duration(float64(d) * factor)
	}
	if d > limit {
		d = limit
	}
	return d
}
