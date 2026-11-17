# go-workflow-service

A small workflow engine and REST service. Describe a DAG of tasks in YAML (or
JSON), submit it, and the service runs the tasks in dependency order, retries
what can be retried, and records status, messages and outputs. Tasks can use
`${...}` templates to consume the outputs of upstream tasks.

* Runs on SQLite out of the box (single binary, no external services).
* CRUD API built on [go-interlocutor](../go-interlocutor): filtering, sorting, paging, OpenAPI at `/openapi.json`.
* Built-in executors: `HTTP`, `HTTPPoller` (poll until a JSONPath condition holds), `Workflow` (child workflow).
* More executors register with `run.RegisterTaskRunner`; `contrib/argo` adds Argo Workflows. It is off unless `WORKFLOW_ARGO_ENABLED=true`, and tasks can only launch an installed `WorkflowTemplate` by name (`templateName` + `parameters`); the namespace and service account are operator settings (`WORKFLOW_ARGO_NAMESPACE`, `WORKFLOW_ARGO_SERVICE_ACCOUNT`).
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

See `yaml/http.yaml`. The engine is `run.SubmitWorkflowFromYaml`.

## Submitting over REST

`POST /workflow` takes the whole workflow, tasks inline (and optional `data`; a
task may carry `data` too), exactly as in the YAML:

```
curl -XPOST localhost:4880/workflow -d '{"name":"demo","tasks":[
  {"key":"b","executor":"HTTP","dependsOn":["a"],"payload":{"url":"https://example.com/b"}},
  {"key":"a","executor":"HTTP","payload":{"url":"https://example.com/a"}}]}'
```

The service creates the data and the tasks first (in dependency order), then
the workflow with their ids (`taskIds`, `outputDataId`), then writes the
workflow id into each task, and defaults the status (`Ready`; `Paused` is the
only other allowed at creation). If any step fails (unknown executor,
dependency cycle, bad status, a store error) everything created so far is
deleted again and the request fails with the reason. `POST /task` does the
same for a task's `data`. Inline `tasks` and `data` are accepted on create
only, and are never echoed back; use the task and data endpoints afterwards.

## Argo Workflows (optional)

`contrib/argo` runs a task as an [Argo Workflows](https://argo-workflows.readthedocs.io/)
workflow on the cluster the service runs in. Build it from `contrib/argo/cmd/go-workflow-service-argo`.

It is **off unless `WORKFLOW_ARGO_ENABLED=true`**: anyone who can create a task can start
workflows with the service's cluster credentials, so enable it only behind real authn/authz.

A task can only launch a **WorkflowTemplate that already exists in the cluster**; it cannot
send a manifest, a namespace or a service account.

```yaml
- key: align
  executor: Argo
  payload:
    templateName: align-reads      # metadata.name of the WorkflowTemplate
    parameters: {sample: s1}       # becomes the workflow's arguments
```

Install the template yourself, once, with `kubectl` (or your usual cluster deployment):

```yaml
apiVersion: argoproj.io/v1alpha1
kind: WorkflowTemplate           # not "Workflow"
metadata:
  name: align-reads              # the task's templateName; fixed, no generateName
spec:
  entrypoint: main               # must name a template below
  arguments:
    parameters:
    - name: sample
      value: default
  templates:
  - name: main
    container:
      image: busybox
      command: [echo]
      args: ["aligning {{workflow.parameters.sample}}"]
```

```
kubectl -n <namespace> apply -f align-reads.yaml
kubectl -n <namespace> get workflowtemplates
```

The template must be in the namespace the service uses. Use spaces, not tabs, in YAML.
To write templates (steps, DAGs, artifacts, retries, resources) see Argo's docs on
[WorkflowTemplates](https://argo-workflows.readthedocs.io/en/latest/workflow-templates/).

| Variable | Meaning |
|---|---|
| `WORKFLOW_ARGO_ENABLED` | must be `true`, or Argo tasks are rejected |
| `WORKFLOW_ARGO_NAMESPACE` | namespace for workflows; default: the service pod's namespace, else `default` |
| `WORKFLOW_ARGO_SERVICE_ACCOUNT` | service account the workflows run as; default: the namespace's default |
| `WORKFLOW_DEBUG=true` | keep Argo workflows after the task ends, for `kubectl get workflow -o yaml` |

If a task fails with `template reference X.Y not found`, template `X` exists but has no
template named `Y`: check `spec.entrypoint` against `spec.templates[*].name`.

## Running more than one monitor

Any number of service instances (or monitors in one process) can share a
database. A monitor must hold a **lease** on a workflow to run it: a claim
(`claimedBy`) that expires (`leaseUntil`, 60 s, renewed every 20 s). Claiming is
a single conditional store update, so when monitors race exactly one wins. If
the owner crashes or stalls, the lease lapses and another monitor resumes the
workflow (running tasks are re-monitored, not restarted); writes to the workflow
by a monitor that has lost its lease are rejected. The lease fields are internal:
they never appear in API responses and cannot be written through the API.

Tasks are the unit of side effects, so make them idempotent where you can: a
task that was mid-flight when its monitor stalled may be observed by two
monitors briefly. SQLite is fine for several monitors inside one process; for
several processes or machines use Postgres (`store.OpenGORM`) or MongoDB.

## Layout

`model/` records · `store/` database backends · `api/` REST · `run/` engine ·
`server/` wiring · `contrib/` optional modules (own `go.mod`): `argo`, `mongo`.

## License

BSD 3-Clause. See LICENSE.
