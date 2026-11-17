// Command go-workflow-service serves the workflow CRUD API on SQLite.
//
// Configuration (environment):
//
//	PORT                   listen port (default 4880)
//	WORKFLOW_DB            SQLite file path (default ./workflow.db)
//	ORIGIN_ALLOWED         comma-separated CORS origins (default: none)
//
// NOTE: the service performs no authentication or authorization. Run it behind
// an authenticating proxy (see README).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/aifimmunology/go-workflow-service/server"
	"github.com/aifimmunology/go-workflow-service/store"
)

func main() {
	path := os.Getenv("WORKFLOW_DB")
	if path == "" {
		path = "workflow.db"
	}
	stores, err := store.OpenSQLite(path)
	if err != nil {
		slog.Error("could not open database", "error", err)
		os.Exit(1)
	}
	defer stores.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := server.Run(ctx, stores, server.ConfigFromEnv()); err != nil {
		slog.Error("server failed", "error", err)
		stores.Close()
		os.Exit(1)
	}
}
