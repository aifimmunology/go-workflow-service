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
1. **Authentication**: deliberately absent (anonymous + skip-authorize, documented in README); the service listens on loopback unless `WORKFLOW_LISTEN` says otherwise. Whether to ship a reference Authenticate/Authorize is undecided.
2. Leases are verified on SQLite only (not Postgres or MongoDB); lease times are compared as UTC.
3. **Publishing**: tag a new root version (the contrib modules pin v0.0.1, which predates much of this), then tag `contrib/argo` and `contrib/mongo` (see RELEASING.md). CI is written but fails until go-interlocutor is public (see the note in `.github/workflows/ci.yml`).
4. **Retention**: nothing deletes finished workflows, tasks or data.
5. Task writes are not fenced by the lease (workflow writes are), so a task can run twice after a monitor stops; tasks should be idempotent.
6. Deferred on purpose: `forEach` fan-out (sub-workflows whose number depends on run-time data).

## Done since
The API is create/read for workflows and read-only for tasks and data (405 for anything else), with pause, cancel, resume and reset endpoints that act on whole workflow trees; submission always creates new records and a Workflow task defines its sub-workflow inline. Per-workflow leases and multiple monitors; REST submit with rollback; YAML submission and inline sub-workflows; per-task retry policy, manual resume/reset; `Engine` replaces package-level state; monitors release their leases on shutdown; HTTP tasks do not retry unless asked; loopback-only default listener; host allowlist that fails closed; Argo restricted to installed WorkflowTemplates and off by default.
