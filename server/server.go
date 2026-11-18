// Package server wires the CRUD API into an HTTP server.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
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
	Port string // default 4880
	// Listen is the address to listen on. Empty means loopback only
	// (127.0.0.1:Port), so a service that was just started can be reached only
	// from this machine. Any other address (":4880", "0.0.0.0:4880", a LAN IP)
	// is an explicit choice to accept connections from the network, and since the
	// API does no authentication, the operator then owns protecting it.
	Listen         string
	AllowedOrigins []string
	// Monitor runs the workflow engine in this process. Default via
	// ConfigFromEnv: true; set WORKFLOW_MONITOR=false for an API-only node.
	Monitor bool
	// MonitorClass restricts the engine to workflows of one class ("" = all).
	MonitorClass string
	// WebhookURL, if set, receives a POST when a workflow finishes.
	WebhookURL, WebhookToken string
}

// ConfigFromEnv reads PORT, WORKFLOW_LISTEN, ORIGIN_ALLOWED and the other WORKFLOW_* variables.
func ConfigFromEnv() Config {
	c := Config{
		Port:         os.Getenv("PORT"),
		Listen:       os.Getenv("WORKFLOW_LISTEN"),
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

// listenAddr is the address to listen on and whether it accepts connections
// from beyond this machine.
func listenAddr(cfg Config) (addr string, remote bool, err error) {
	port := cfg.Port
	if port == "" {
		port = "4880"
	}
	if cfg.Listen == "" {
		return net.JoinHostPort("127.0.0.1", port), false, nil
	}
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return "", false, fmt.Errorf("WORKFLOW_LISTEN %q must look like host:port (e.g. 0.0.0.0:4880): %w", cfg.Listen, err)
	}
	return cfg.Listen, !isLoopbackHost(host), nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback() // "" and 0.0.0.0 are not loopback
}

// Run serves until ctx is cancelled, then shuts down gracefully.
func Run(ctx context.Context, stores *store.Stores, cfg Config) error {
	log := slog.Default()
	addr, remote, err := listenAddr(cfg)
	if err != nil {
		return err
	}
	if remote {
		log.Warn("listening beyond this machine, and this service performs no authentication or authorization; "+
			"put an authenticating proxy in front of it or restrict who can reach "+addr, "addr", addr)
	} else {
		log.Info("listening on loopback only; set WORKFLOW_LISTEN (e.g. 0.0.0.0:4880) to accept connections from other machines, "+
			"after making sure something authenticates them", "addr", addr)
	}
	eng := run.NewEngine(stores)
	if cfg.WebhookURL != "" {
		eng.Notifier = run.WebhookNotifier(cfg.WebhookURL, cfg.WebhookToken)
	}
	// However Run ends, stop the monitor and wait (briefly) for it to release
	// the leases on the workflows it was running, so another monitor can take
	// them over at once.
	monCtx, stopMonitor := context.WithCancel(ctx)
	monitorDone := make(chan struct{})
	defer func() {
		stopMonitor()
		select {
		case <-monitorDone:
		case <-time.After(10 * time.Second):
			log.Warn("the monitor did not stop in time; its workflow leases will expire on their own")
		}
	}()
	if cfg.Monitor {
		go func() {
			defer close(monitorDone)
			eng.RunMonitor(monCtx, cfg.MonitorClass)
		}()
	} else {
		close(monitorDone)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.Handle("/", api.NewRouter(eng))
	h := handlers.CORS(
		handlers.AllowedOrigins(cfg.AllowedOrigins),
		handlers.AllowedHeaders([]string{"X-Requested-With", "Content-Type", "Authorization"}),
		handlers.AllowedMethods([]string{"GET", "HEAD", "POST", "DELETE", "PUT", "OPTIONS"}),
	)(mux)
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second}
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
