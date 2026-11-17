// Package server wires the CRUD API into an HTTP server.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aifimmunology/go-workflow-service/api"
	"github.com/aifimmunology/go-workflow-service/run"
	"github.com/aifimmunology/go-workflow-service/store"
	"github.com/gorilla/handlers"
)

// Config configures Run.
type Config struct {
	Port           string // default 4880
	AllowedOrigins []string
	// Monitor runs the workflow engine in this process. Default via
	// ConfigFromEnv: true; set WORKFLOW_MONITOR=false for an API-only node.
	Monitor bool
	// MonitorClass restricts the engine to workflows of one class ("" = all).
	MonitorClass string
	// WebhookURL, if set, receives a POST when a workflow finishes.
	WebhookURL, WebhookToken string
}

// ConfigFromEnv reads PORT, ORIGIN_ALLOWED and the WORKFLOW_* variables.
func ConfigFromEnv() Config {
	c := Config{
		Port:         os.Getenv("PORT"),
		Monitor:      !strings.EqualFold(os.Getenv("WORKFLOW_MONITOR"), "false"),
		MonitorClass: os.Getenv("WORKFLOW_MONITOR_CLASS"),
		WebhookURL:   os.Getenv("WORKFLOW_WEBHOOK_URL"),
		WebhookToken: os.Getenv("WORKFLOW_WEBHOOK_TOKEN"),
	}
	for _, o := range strings.Split(os.Getenv("ORIGIN_ALLOWED"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			c.AllowedOrigins = append(c.AllowedOrigins, o)
		}
	}
	return c
}

// Run serves until ctx is cancelled, then shuts down gracefully.
func Run(ctx context.Context, stores *store.Stores, cfg Config) error {
	log := slog.Default()
	if cfg.Port == "" {
		cfg.Port = "4880"
	}
	log.Warn("this service performs no authentication or authorization; run it behind an authenticating proxy")
	run.Init(stores)
	if cfg.WebhookURL != "" {
		run.Notifier = run.WebhookNotifier(cfg.WebhookURL, cfg.WebhookToken)
	}
	if cfg.Monitor {
		go run.MonitorWorkflows(cfg.MonitorClass)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.Handle("/", api.NewRouter(stores))
	h := handlers.CORS(
		handlers.AllowedOrigins(cfg.AllowedOrigins),
		handlers.AllowedHeaders([]string{"X-Requested-With", "Content-Type", "Authorization"}),
		handlers.AllowedMethods([]string{"GET", "HEAD", "POST", "DELETE", "PUT", "OPTIONS"}),
	)(mux)
	srv := &http.Server{Addr: ":" + cfg.Port, Handler: h, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", srv.Addr)
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
