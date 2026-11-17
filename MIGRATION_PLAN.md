# Status and remaining work

## Done
- No dependency on any private module; the only aifimmunology module required is go-interlocutor (via local `replace` until tagged).
- CRUD on go-interlocutor + SQLite (`store/`, `api/`); MongoDB in `contrib/mongo`.
- The engine (`run/`) now persists through `store.Stores` directly. The HTTP self-calls, ledger/tracer coupling, GCP logging/Pub/Sub and the `run`-as-library surface are removed.
- Core executors: `HTTP`, `HTTPPoller` (headers, `$WORKFLOW_SECRET_*`, host allowlist), `Workflow`. Argo is `contrib/argo`.
- The service runs and monitors workflows itself (`server/`); completion webhook replaces Pub/Sub.
- BSD-3 LICENSE. Fresh git history.

## Removed (still present in the original repo)
GoLambda / GithubLambda / CloudRun / CloudBuild / Hera executors, Argo "lambda" templates, GCP log fetching, process/trace/IDE helpers, the Mongo data migration.

## Remaining
1. **Authentication**: deliberately absent (anonymous + skip-authorize, documented in README). Decide whether to ship a reference Authenticate/Authorize.
2. ~~Multiple monitors~~ done: per-workflow leases (`run/lease.go`), fenced writes, tests incl. two-monitor exactly-once and takeover. Not yet verified against Postgres or MongoDB (only SQLite); lease times are compared as UTC.
3. **Package-level state in `run`** (`Init`, `MonitorId`, run cache, `Notifier`): fold into an `Engine` struct so tests and embedders can have several.
4. **Monitor shutdown**: `MonitorWorkflows` has no stop; wire it to the server context.
5. **Tag go-interlocutor** and drop the `replace` directives; then Dockerfile can build from the repo alone.
6. **CI**, golden-path docs for YAML (executors, templating, retries), and tests for `HTTPPoller` against the SQLite store.
7. **Retention**: nothing deletes finished workflows, tasks or data.
