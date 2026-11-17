// Command go-workflow-service-argo is go-workflow-service with the Argo
// executor included. Configuration is the same as the core service.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	_ "github.com/aifimmunology/go-workflow-service/contrib/argo"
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
		slog.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
