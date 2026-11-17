# go-workflow-service

A small workflow engine and REST service. Describe a DAG of tasks in YAML (or
JSON), submit it, and the service runs the tasks in dependency order, retries
what can be retried, and records status, messages and outputs. Tasks can use
`${...}` templates to consume the outputs of upstream tasks.

* Runs on SQLite out of the box (single binary, no external services).
* CRUD API built on [go-interlocutor](../go-interlocutor): filtering, sorting, paging, OpenAPI at `/openapi.json`.
* Built-in executors: `HTTP`, `HTTPPoller` (poll until a JSONPath condition holds), `Workflow` (child workflow).
* More executors register with `run.RegisterTaskRunner`; `contrib/argo` adds Argo Workflows.
* Other databases: any GORM dialect via `store.OpenGORM`; MongoDB via `contrib/mongo`.

## Run

```
go run .
curl localhost:4880/workflow
open http://localhost:4880/ui/          # live workflow view; /ui/flow/{id} draws the DAG
```

## ⚠️ Authentication and authorization

**This service performs no authentication and no authorization.** Every route,
including create/update/delete and the UI, is open to anyone who can reach the
port. It was built to run behind Google IAP, which authenticates users before
requests arrive. Routes are declared with go-interlocutor's `AllowAnonymous()`
and `SkipAuthorize()` (see `api/api.go`) to say so explicitly.

**You must provide your own before deploying**: an authenticating reverse
proxy (IAP, oauth2-proxy, a mesh), or replace those two calls with
`Authenticate` / `Authorize` functions. Also remember that HTTP tasks make
requests from inside your network on behalf of anyone who can create a
workflow: set `WORKFLOW_HTTP_ALLOWED_HOSTS`.

| variable | meaning |
|---|---|
| `PORT` | listen port (4880) |
| `WORKFLOW_DB` | SQLite file (`workflow.db`) |
| `WORKFLOW_MONITOR=false` | API only; do not run workflows in this process |
| `WORKFLOW_MONITOR_CLASS` | only run workflows of this class (default: all) |
| `WORKFLOW_WEBHOOK_URL`, `WORKFLOW_WEBHOOK_TOKEN` | POST here when a workflow finishes |
| `WORKFLOW_HTTP_ALLOWED_HOSTS` | comma-separated hosts HTTP tasks may call. **Set this on any shared deployment**: unset means any host, which lets whoever can create workflows make this service call into its own network |
| `WORKFLOW_SECRET_*` | secrets HTTP task headers can reference as `$WORKFLOW_SECRET_NAME` |
| `ORIGIN_ALLOWED` | CORS origins |

UI: `/ui/` and `/ui/flow/{id}`. Extra routes: `GET /workflow/{id}/full`, `GET /workflow/{id}/events` (SSE), `GET /task/{id}/logs`.

## Submitting workflows

See `yaml/http.yaml`. The engine is `run.SubmitWorkflowFromYaml`. Run only one
monitor per database: multiple monitors would run the same workflow twice
(lease-based claiming is planned).

## Layout

`model/` records · `store/` database backends · `api/` REST · `run/` engine ·
`server/` wiring · `contrib/` optional modules (own `go.mod`): `argo`, `mongo`.

## License

BSD 3-Clause. See LICENSE.
