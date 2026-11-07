# homelab-agents

The Super-agent design (DeepSeek Harness) running in
the homelab k3s cluster. Deployment, RBAC, network policies and secrets live in the homelab repo
(`k3s/platform/85-agents.yaml`, develop.md section 24).

```
 dashboard (Agents page, ⌘K) ─┐                                     ┌─► Worker = one k8s Job per task
 Slack #agents / DM (Socket)  ─┼─► hub: gate → thread routing ─────►│   (Claude Code, sonnet/opus, own pod,
                               │        → Router (haiku, batched)    │    Claude token + its task's hub token,
                               │        → outbox (only the Router    │    <untrusted> text, bg commands capped)
                               │          writes to people)          └─► checkpoints → hub (state, summary,
 watchdog CronJob (15 min) ────┘   state: SQLite on PVC hub-data          attention, REPORT.md)
```

| Design point (report 02) | Where |
| --- | --- |
| D1 Router only talks and dispatches, light model | `agents/router.py`, `agents/hub.py` |
| D2 batch the backlog into one call (max 10) | `router.round_` |
| D3 deterministic gate first, observe mode for new rules | `agents/gate.py` |
| D4 tasks subscribe to threads; follow-ups skip the Router | `Store.route_subscriptions` |
| D5 summary ≤600 chars + report file, state + attention | `agents/worker.py`, hub checkpoint |
| D7 long commands in the background, 30-minute cap | `agents/bg.py` |
| D8 channel rules: ≤100 words, only decision / review / failure, no tool traces | `agents/channels.py` |
| D9 state in one store, stateless workers that can be restarted | SQLite on PVC; Jobs |
| D10 watchdog outside the system, report only | `agents/watchdog.py`, `deploy/watchdog.yaml` |
| D11 third-party text tagged `<untrusted>`, worker isolation by pod, not by regex | `worker.untrusted`, `launcher.render_job` |

## Who can talk to it (Slack)

- `SLACK_ALLOWED_USERS` in `deploy/config.yaml` (ConfigMap `agents-config`): comma-separated Slack user ids.
  When set, only those users' messages become events; anyone else gets one polite "not authorised"
  reply per day and is logged with their user id. When empty, every member of the workspace can start
  tasks (workers run with `--dangerously-skip-permissions`), and the hub logs a warning at startup.
- Messages from other workspaces (Slack Connect, `user_team` ≠ our team) are always ignored.
- The dashboard is reached only through the dashboard's own login.

## Phase 1 limits

- A task ends when its worker exits: ready, failed, dropped, blocked, or out of steps (8). A finished
  task takes no more messages (the Router does not forward to it, its threads no longer route to it);
  to go on, ask again and the Router dispatches a new task. Resuming a blocked task is phase 2.
- The watchdog only reports; nothing is restarted automatically.

## Develop

```bash
python3 -m unittest discover -s tests   # unit tests
scripts/smoke.sh                        # end to end with a fake `claude` (tests/fake/claude)
git config core.hooksPath .githooks     # local gate: CI + Claude review before pushing to main
```

CI/CD as in homelab-dashboard: local pre-push gate (tests, smoke, image, Claude review with your own
login), then GitHub test → image `ghcr.io/yimin12/homelab-agents:sha-<commit>` → Trivy → deploy bump;
Argo CD (app `agents`) syncs `deploy/`. Workers run the hub's own image.

## Secrets (namespace agents; all also in Vault, Vaultwarden, ~/.homelab)

| Secret | Keys | Made by (homelab `scripts/`) |
| --- | --- | --- |
| `claude` | `CLAUDE_CODE_OAUTH_TOKEN` | `save_agents_claude_token.py` (from `claude setup-token`) |
| `slack` | `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` | `save_agents_slack.py` (app from `slack-app-manifest.yaml`) |
| Hub, workers, watchdog and executor | Configure separate credentials appropriate to each role. | Provision credentials for the target deployment. |
| `ghcr-pull` | image pull | `save_ghcr_pull.py --namespace agents` |
