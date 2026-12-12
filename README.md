# homelab-agents

A self-hosted Claude Code orchestrator that routes requests from Slack or an HTTP API to Kubernetes workers and tracks their progress in a central hub.

![Architecture overview showing the hub between incoming requests, Kubernetes workers, and a pull-based Mac executor](docs/images/architecture.svg)

## What it does

- Accepts requests from Slack or a dashboard API, dispatches tasks, and routes follow-ups to the active worker.
- Tracks worker checkpoints, review-ready reports, and failures in SQLite. The router relays selected updates through an outbox.
- Queues named capabilities for a Mac executor, such as reading an Obsidian note. Tasks can wait while the executor is offline.
- Runs a watchdog and a separate infrastructure doctor. The doctor records incidents and uses an approval queue for host actions.
- Synchronizes agents' skills and other context files to a separate searchable index exposed through read-only MCP tools.

## Architecture

```mermaid
flowchart LR
    Input["Slack / dashboard API"] --> Gate["Rule gate and thread routing"]
    Gate -->|"New work"| Router["Batched model router"]
    Gate -->|"Subscribed follow-up"| Worker["Claude Code worker Job"]
    Router -->|"Dispatch"| Worker
    Router -->|"Selected updates"| Output["Outbox"]
    Worker -->|"Checkpoints and reports"| DB[("Hub SQLite")]
    DB --> Router
    Worker -->|"Named capability"| Queue["Executor queue in hub"]
    Queue --- DB
    Mac["Mac executor"] -->|"Claim, heartbeat, result"| Queue
    Watch["Watchdog / doctor CronJobs"] -->|"Escalations / incidents"| DB
```

The [hub](agents/hub.py) owns task state, the outbox, and the executor queue. A single replica mounts the SQLite volume in the [Kubernetes deployment](deploy/hub.yaml). The [launcher](agents/launcher.py) can create Kubernetes Jobs or run local subprocesses for the smoke test.

The context index has a separate [HTTP and MCP service](ctxdb/server.py), [PostgreSQL storage](ctxdb/store.py), and a [host-side sync daemon](ctxsync/ctxsync.py). Hosts supply the source files. The daemon backs up files before applying queued updates and checks the base hash for conflicts.

## Engineering highlights

- **Spend fewer model calls on routing.** Deterministic rules and thread subscriptions run first. The router sends the remaining events in batches of up to 10 by default, with one model call per batch. [Router](agents/router.py) · [Rule gate](agents/gate.py)
- **Scope worker access to a task.** Each Kubernetes Job runs as non-root with a read-only root filesystem, workspace volumes, resource limits, and a deadline. The launcher omits the pod's service-account token and gives the worker its own task-scoped hub credential. [Job definition](agents/launcher.py) · [Token derivation](agents/safety.py)
- **Recover work from interruptions.** The router releases claimed events after restart and retries a failing event on its own. Executor leases expire and return work to the queue within a retry limit. The Mac writes results to disk before submitting them so it can retry delivery. [Router](agents/router.py) · [Lease queue](agents/execq.py) · [Executor](mac-executor/executor.py)
- **Constrain infrastructure changes.** The doctor checks that a dry-run admission canary is rejected before performing remediation writes. Its playbook checks targets and rate limits, and host actions go through the approval runner. [Doctor](agents/doctor.py) · [Playbook](agents/doctor_playbook.py) · [Incident and approval state](agents/doctor_hub.py)

## Tech stack

| Component | Stack |
| --- | --- |
| Hub, workers, and watchdog | Python standard library, SQLite, Claude Code CLI |
| Cluster deployment | Docker, Kubernetes Jobs and CronJobs, Kustomize |
| Desktop execution | Python, macOS launchd and Keychain |
| Context index | PostgreSQL with pgvector, psycopg, FastEmbed, MCP |

## Getting started

From a local checkout, run the smoke test with Python 3.13, Bash, Git, and curl. This path uses a fake Claude CLI, a loopback HTTP server, and a temporary Obsidian vault. It exercises the hub, a worker subprocess, and the executor without cluster services or real credentials.

```bash
bash scripts/smoke.sh
```

The script submits a demo request, waits for the executor job to queue, starts the executor, and checks that the job completes and the worker report reaches the outbox.

The [cluster manifests](deploy/) depend on homelab-provisioned resources such as a namespace, service accounts and RBAC, network and admission policies, persistent storage, and credentials. The live worker path needs a Claude Code credential. Slack uses credentials and an app configured from the [Slack manifest](slack-app-manifest.yaml). The [context service](deploy-context/) and [macOS executor](mac-executor/) have their own configuration.

## Tests

```bash
CI_DOCKER=0 bash scripts/ci.sh
```

The local Python 3.13 run reported 361 cases via `unittest` discovery, with 349 passing and 12 skipped because `PG_TEST_DSN` was unset. The separate [fake-model smoke test](scripts/smoke.sh) also passed. The optional PostgreSQL store tests require a pgvector-enabled test database.

## Status and limitations

- The locally verified path uses simulated model responses and a test vault. Live Slack, Kubernetes, model credentials, and macOS service setup require their respective environments.
- This checkout contains homelab deployment configuration. Review the image references, bindings, and doctor mode before applying it. The checked-in [doctor CronJobs](deploy/doctor.yaml) select `fix`.
