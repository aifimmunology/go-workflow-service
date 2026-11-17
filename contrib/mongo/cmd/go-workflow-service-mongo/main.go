// Command go-workflow-service-mongo serves the workflow CRUD API on MongoDB.
//
//	WORKFLOW_MONGO_URI  connection string (default mongodb://localhost:27017)
//	WORKFLOW_MONGO_DB   database name (default Workflow)
//
// plus the variables read by server.ConfigFromEnv.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	wmongo "github.com/aifimmunology/go-workflow-service/contrib/mongo"
	"github.com/aifimmunology/go-workflow-service/server"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stores, err := wmongo.Open(ctx, env("WORKFLOW_MONGO_URI", "mongodb://localhost:27017"), env("WORKFLOW_MONGO_DB", "Workflow"))
	if err != nil {
		slog.Error("could not connect to mongo", "error", err)
		os.Exit(1)
	}
	defer stores.Close()
	if err := server.Run(ctx, stores, server.ConfigFromEnv()); err != nil {
		slog.Error("server failed", "error", err)
		stores.Close()
		os.Exit(1)
	}
}
