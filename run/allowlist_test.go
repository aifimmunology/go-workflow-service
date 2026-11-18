package run

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHostAllowlist(t *testing.T) {
	for _, c := range []struct {
		name, env, host string
		blocked         bool
		mention         string
	}{
		{"unset blocks everything", "", "example.com", true, "is not set"},
		{"blank blocks everything", "  ", "example.com", true, "is not set"},
		{"star allows any host", "*", "example.com", false, ""},
		{"star among others", "a.com, * ", "example.com", false, ""},
		{"listed host", "a.com,b.com", "b.com", false, ""},
		{"case insensitive", "A.com", "a.COM", false, ""},
		{"unlisted host", "a.com", "example.com", true, "not in " + AllowedHostsEnv},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(AllowedHostsEnv, c.env)
			err := checkHostAllowed(c.host)
			if (err != nil) != c.blocked {
				t.Fatalf("host %q env %q: err = %v, want blocked=%v", c.host, c.env, err, c.blocked)
			}
			if err != nil && !strings.Contains(err.Error(), c.mention) {
				t.Errorf("error %q should mention %q", err, c.mention)
			}
		})
	}
}

// The error a task fails with must say why.
func TestBlockedTaskSaysWhy(t *testing.T) {
	t.Setenv(AllowedHostsEnv, "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the request must not be made")
	}))
	defer server.Close()
	err := (&HttpTaskPayload{URL: server.URL}).Validate()
	if err == nil || !strings.Contains(err.Error(), AllowedHostsEnv) || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("validate error should explain the allowlist, got: %v", err)
	}
	if err = (&HttpPollTaskPayload{URL: server.URL, Success: []string{"$.a == 1"}}).Validate(); err == nil ||
		!strings.Contains(err.Error(), AllowedHostsEnv) {
		t.Fatalf("poller validate error should explain the allowlist, got: %v", err)
	}
}

func TestRedirectsToUnlistedHostsAreBlocked(t *testing.T) {
	var reached bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { reached = true }))
	defer target.Close()
	// the target is reached as "localhost", which is not on the list below
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, strings.Replace(target.URL, "127.0.0.1", "localhost", 1), http.StatusFound)
	}))
	defer redirect.Close()
	t.Setenv(AllowedHostsEnv, "127.0.0.1")

	req, _ := http.NewRequest("GET", redirect.URL, nil)
	_, err := (&http.Client{CheckRedirect: checkRedirect}).Do(req)
	if err == nil || !strings.Contains(err.Error(), AllowedHostsEnv) {
		t.Fatalf("redirect to an unlisted host should fail naming the allowlist, got %v", err)
	}
	if reached {
		t.Error("the redirect target was contacted")
	}
}
