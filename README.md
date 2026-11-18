# go-workflow-service

A small workflow engine and REST service. Describe a DAG of tasks in YAML (or
JSON), submit it, and the service runs the tasks in dependency order, retries
what can be retried, and records status, messages and outputs. Tasks can use
`${...}` templates to consume the outputs of upstream tasks.

* Runs on SQLite out of the box (single binary, no external services).
* A small REST API built on [go-interlocutor](../go-interlocutor): create and read workflows, read tasks and data (filtering, sorting, paging, OpenAPI at `/openapi.json`), and pause, cancel, resume or reset a workflow. Nothing else can change a record (see [The API](#the-api)).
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
workflow: set `WORKFLOW_HTTP_ALLOWED_HOSTS` (HTTP tasks fail until you do).

| variable | meaning |
|---|---|
| `PORT` | listen port (4880) |
| `WORKFLOW_LISTEN` | listen address, `host:port`. **Default: loopback only** (`127.0.0.1:PORT`), reachable from this machine alone. Set it (e.g. `0.0.0.0:4880`) to accept connections from other machines; see [Listening and Docker](#listening-and-docker) |
| `WORKFLOW_DB` | SQLite file (`workflow.db`) |
| `WORKFLOW_MONITOR=false` | API only; do not run workflows in this process |
| `WORKFLOW_MONITOR_CLASS` | only run workflows of this class (default: all) |
| `WORKFLOW_WEBHOOK_URL`, `WORKFLOW_WEBHOOK_TOKEN` | POST here when a workflow finishes |
| `WORKFLOW_HTTP_ALLOWED_HOSTS` | comma-separated hosts HTTP and HTTPPoller tasks may call, or `*` for any host. **Unset or empty, every HTTP task fails** with an error naming this variable. Redirects are checked against the list too. `*` lets whoever can create workflows make this service call into its own network |
| `WORKFLOW_SECRET_*` | secrets HTTP task headers can reference as `$WORKFLOW_SECRET_NAME` |
| `ORIGIN_ALLOWED` | CORS origins |

UI: `/ui/` and `/ui/flow/{id}`. Extra routes: `GET /workflow/{id}/full`, `GET /workflow/{id}/events` (SSE), `GET /task/{id}/logs`.

## Listening and Docker

The API has no authentication, so by default the service listens on loopback only
(`127.0.0.1:4880`): you can reach it from the machine it runs on and from nowhere else.

To accept connections from other machines you must say so, by setting `WORKFLOW_LISTEN`
to a non-loopback address (`WORKFLOW_LISTEN=0.0.0.0:4880` for all interfaces). The service
logs a warning at startup when you do. That setting is your acknowledgement that you have
put authentication and authorization in front of the service, or are otherwise restricting
who can reach it. The service makes no such choice for you.

**Docker:** a container's loopback is its own, so with the default a published port
(`-p 4880:4880`) will refuse connections. The image does not set `WORKFLOW_LISTEN`; to
deploy it you have to add the explicit allow yourself, e.g.
`docker run -e WORKFLOW_LISTEN=0.0.0.0:4880 -p 127.0.0.1:4880:4880 ...` (publishing to
`127.0.0.1` on the host keeps it local too), and likewise in Kubernetes manifests or Compose
files. `PORT` alone does not open the service up. The same applies to platforms that inject
`PORT` (Cloud Run and the like): set `WORKFLOW_LISTEN` there as well.

## Defining workflows

A workflow is a YAML (or JSON) document. Tasks run as soon as the tasks they `dependsOn` have
succeeded, so tasks with no dependency between them run in parallel.

```yaml
name: "sample-${sample}"            # ${name} is filled in when you submit (see below)
class: demo                         # optional; a monitor can be limited to one class
tags: {team: bioinformatics}
data: {sample: "${sample}"}         # optional initial workflow data
tasks:
  - key: fetch                      # unique within the workflow
    executor: HTTP
    timeoutMinutes: 5
    retry: {maxAttempts: 3}         # see "Retries, resume and reset"
    payload:                        # what the executor needs; see its section
      method: POST
      url: "https://api.example.com/samples/${sample}"
      headers: {Authorization: "Bearer $WORKFLOW_SECRET_API_TOKEN"}
  - key: wait
    executor: HTTPPoller
    dependsOn: [fetch]
    payload:
      url: "https://api.example.com/samples/${sample}/status"
      success: ["$.state == \"done\""]
      failure: ["$.state == \"error\""]
      intervalSeconds: 30
  - key: cleanup
    executor: HTTP
    dependsOn: [wait]
    alwaysRun: true                 # run even if a dependency failed
    canFail: true                   # and don't fail the workflow if this fails
    payload: {method: DELETE, url: "https://api.example.com/samples/${sample}"}
```

Workflow fields: `name`, `class`, `status` (`Ready` by default, or `Paused` to create it without running it),
`tags`, `data`, `tasks`. Task fields: `key`, `executor`, `payload`, `dependsOn`, `alwaysRun`, `canFail`,
`timeoutMinutes`, `expectedRunMinutes`, `retry`, `tags`, `data`. A field the service does not know is an
error, so a misspelt `dependsOn` is caught when you submit and not ignored. Examples are in `yaml/`.

**Executors.** `HTTP` and `HTTPPoller` are built in (they can only call hosts allowed by
`WORKFLOW_HTTP_ALLOWED_HOSTS`), and `Workflow` runs a sub-workflow (below). `Argo` and any executor
you register with `run.RegisterTaskRunner` come from contrib modules.

**Variables.** `${name}` is replaced when the workflow is submitted, from the values you supply; a
variable that is not supplied is an error. A value that is the whole of a string keeps its type
(a number stays a number), otherwise it is inserted as text. Two forms are left alone and filled in as
the workflow runs: `${workflow.data.some.field}` and `${tasks.<key>.data.some.field}` (and `.tags.`), so a
task can use what an earlier task produced.

### Sub-workflows

A task with `executor: Workflow` runs another workflow as one step. Define it inline, with the same
shape as a top-level workflow:

```yaml
- key: per-sample
  executor: Workflow
  dependsOn: [fetch]
  payload:
    workflow:
      name: qc-and-align
      tasks:
        - {key: qc, executor: HTTP, payload: {url: "https://qc.example.com/${sample}"}}
        - {key: align, executor: HTTP, dependsOn: [qc], payload: {url: "https://align.example.com/${sample}"}}
```

A Workflow task must define its sub-workflow inline: it cannot point at a workflow that already exists. An inline sub-workflow is
created together with its parent (as a `Paused` workflow of its own, in a class no monitor serves) and
the parent runs it when the task's turn comes. If any of it is invalid, the whole submission fails and
nothing is created. Sub-workflows may nest up to 8 deep. They are fixed at submit time: how many there
are and what they contain cannot depend on what an earlier task produces. A sub-workflow's
`${workflow...}` and `${tasks...}` variables refer to the sub-workflow's own data and tasks, so pass
values down with `${name}` submit variables. The task is not retried if the sub-workflow fails (a
finished workflow cannot be run again): resume or reset the parent.

## Submitting workflows

`POST /workflow/submit` takes a definition as the request body (YAML, or JSON), with variables as
`var.NAME=value` query parameters:

```
curl -XPOST 'localhost:4880/workflow/submit?var.sample=s1' \
     -H 'Content-Type: application/yaml' --data-binary @sample.yaml
```

It answers `201` with the created workflow (tasks and data are fetched from their own endpoints, or
`GET /workflow/{id}/full`), or `400` with the reason: a YAML syntax error, an unknown field, a missing
variable, an unknown executor, a dependency cycle, or a problem inside a sub-workflow. Definitions are
limited to 1 MiB. Add `dryRun=true` to check a definition without keeping anything: it answers `200`
with `{"valid": true, "workflow": ...}`, the definition as it would be submitted with variables
replaced, or the same `400` errors.

The service creates the data and the tasks first (in dependency order), then the workflow with their
ids, then writes the workflow id into each task. If any step fails everything created so far is
deleted again.

`POST /workflow` takes the same thing as JSON, with no variables and no YAML (tasks inline, and
optional `data`; a task may carry `data` too):

```
curl -XPOST localhost:4880/workflow -d '{"name":"demo","tasks":[
  {"key":"b","executor":"HTTP","dependsOn":["a"],"payload":{"url":"https://example.com/b"}},
  {"key":"a","executor":"HTTP","payload":{"url":"https://example.com/a"}}]}'
```

Inline sub-workflows work there too. Inline `tasks` and `data` are accepted on create only, and are never
echoed back; read them from the task and data endpoints, or `GET /workflow/{id}/full`. The status defaults to
`Ready`; `Paused` is the only other one allowed at creation, and a new task is always `Ready`. A submission always
creates new records: ids it carries for the workflow's tasks or data are ignored, so it cannot adopt or overwrite
records that exist.

## The API

The engine is the only thing that changes tasks, data and workflow state, so the API is small:

| | Workflows | Tasks | Data |
|---|---|---|---|
| Create | `POST /workflow`, `POST /workflow/submit` (YAML) | not served | not served |
| Read | `GET /workflow`, `GET /workflow/{id}`, `POST /workflow/filter` | `GET /task`, `GET /task/{id}`, `POST /task/filter` | `GET /data`, `GET /data/{id}`, `POST /data/filter` |
| Update, delete | not served | not served | not served |

Anything not served (a `PUT` or `DELETE`, or a `POST /task`) is answered `405 Method Not Allowed`. Tasks and
data come into being only as part of a workflow you create. Extra reads: `GET /workflow/{id}/full` (with its
tasks and data), `GET /workflow/{id}/events` (SSE), `GET /task/{id}/logs`; the UI is at `/ui/`.

A workflow is changed only through four requests, each answering with the workflow:

| Request | Allowed when | Effect |
|---|---|---|
| `POST /workflow/{id}/pause` | `Ready`, `Running` | no more tasks start; tasks already running finish |
| `POST /workflow/{id}/cancel` | `Ready`, `Running`, `Paused` | no more tasks start, and tasks that can be interrupted are (pollers, Argo) |
| `POST /workflow/{id}/resume` | `Paused`, `Canceled`, `Failed` | failed, skipped and canceled tasks go back to `Ready`, succeeded tasks keep their results, the workflow runs again |
| `POST /workflow/{id}/reset` | any | every task goes back to `Ready` and the workflow runs from the beginning |

Pause and cancel take effect on a running workflow at once, without waiting for it, and the monitor cannot
overwrite them. A workflow in a state a request does not allow answers `409`, an unknown one `404`. Sub-workflows
are controlled only through the workflow that contains them: the request applies to the whole tree, and a
request naming a sub-workflow directly answers `409`. A task already running when you pause or cancel is not
killed unless its executor can be interrupted, so tasks should be idempotent.

## Retries, resume and reset

**Retries belong to tasks.** A task that fails is retried according to its `retry` policy:

```yaml
- key: fetch
  executor: HTTP
  retry: {maxAttempts: 4, backoffSeconds: 5, factor: 2, maxBackoffSeconds: 120}
```

`maxAttempts` counts every try, the first included; `1` means no retries. **HTTP
tasks and Argo tasks do not retry unless you ask**: HTTP makes one request (add `retries: N` to
the payload to repeat a failed request N times with backoff inside the one attempt, or a `retry`
policy on the task to repeat the whole task), and Argo retries inside the cluster (a template's
`retryStrategy`). A task that sets no policy gets its runner's default, which is a single attempt
for the runners shipped here. A runner can mark an error permanent (`run.Permanent(err)`) when the
same input would fail again: a bad payload, an unknown template, a 4xx. Those are never retried.
`attempt` on the task shows the tries so far.

**The engine never re-runs a workflow by itself.** When a task is out of attempts the workflow fails;
`resume` and `reset` (see [The API](#the-api)) restart one on request. Resume brings back the sub-workflows of
every task that will run again as well. Both answer `409` if a monitor currently holds the workflow (try again
when it has stopped). Tasks may run more than once across a resume or reset, so make them idempotent where you can.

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

Canceling the workflow stops a running Argo task: the Argo workflow is deleted.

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

**Shutdown.** When the service is stopped (SIGINT/SIGTERM) its monitor stops taking work and
releases the lease on every workflow it was running, so another monitor picks them up straight
away instead of waiting up to 60 s for the leases to expire. Tasks that were in flight are not
cancelled and not reported as finished: the workflow stays `Running` and its next monitor
re-monitors them, which is another reason to make tasks idempotent.

## Using the engine from Go

Everything that touches the database goes through an `Engine`, so a process can run several
(each with its own stores and monitors) and tests can have their own:

```go
stores, _ := store.OpenSQLite("workflow.db")
eng := run.NewEngine(stores)      // LeaseTTL, LeaseHeartbeat, PollInterval, Notifier can be set here
go eng.RunMonitor(ctx, "")        // returns after ctx is cancelled and the leases are released
router := api.NewRouter(eng)
```

`run.RegisterTaskRunner` adds an executor for every engine made afterwards (a contrib package calls
it from `init`); `eng.RegisterTaskRunner` adds one to a single engine.

## Layout

`model/` records · `store/` database backends · `api/` REST · `run/` engine ·
`server/` wiring · `contrib/` optional modules (own `go.mod`): `argo`, `mongo`.

## License

BSD 3-Clause. See LICENSE.
