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
| D6 speculative execution: new issues -> sandbox reproduce + fix -> draft PR only with proof | `agents/github.py`, `agents/speculative.py` |
| D9 (phase 2) store/compute split: named jobs for the Mac, leased, offline-safe | `agents/execq.py`, `agents/capabilities.py`, `mac-executor/` |
| D10 watchdog outside the system, report only | `agents/watchdog.py`, `deploy/watchdog.yaml` |
| D11 third-party text tagged `<untrusted>`, worker isolation by pod, not by regex | `worker.untrusted`, `launcher.render_job` |

## Homelab doctor (巡检)

`agents/doctor.py` with `doctor_checks.py`, `doctor_playbook.py`, `doctor_diag.py` (in the CronJobs) and
`doctor_hub.py` (in the hub). Two CronJobs in `deploy/doctor.yaml`, ServiceAccount `agents-doctor` (RBAC, network
policy, admission policies and `internal/DOCTOR_TOKEN` live in the homelab repo):

- `doctor` (`DOCTOR_TASK=check`, `7 * * * *`): nodes (the ephemeral desktop `ubuntu-5090` is only a note, and
  while it is off or gone, so are its pods, Pending pods and workloads that can only be scheduled there, and the
  ready-replica shortfall they cause), pods
  (Failed/Unknown, CrashLoopBackOff/ImagePullBackOff/ErrImagePull/CreateContainerConfigError, Pending or not Ready
  > 10 min, restart spikes of +3 since the last run), Deployments/StatefulSets/DaemonSets short of ready > 15 min,
  CronJobs whose last Job failed and stale failed Jobs, Argo CD apps not Synced/Healthy > 15 min, certificates not
  Ready or expiring within 14 days, Alertmanager (minus Watchdog, InfoInhibitor and the Kube* alerts a check
  covers for the same object; rollout-stuck, generation-mismatch, KubeDaemonSetMisScheduled and
  KubeJobNotCompleted always pass, KubeJobFailed only for Jobs of no CronJob), sealed Vault pods and the HTTP probes of ConfigMap `doctor-config`. A broken check is a finding itself.
- `doctor-approvals` (`DOCTOR_TASK=approvals`, every 5 minutes): runs what the owner approved, nothing else.

Tier 1 (only with `DOCTOR_MODE=fix`; shipped as `report`): `restart_pod` (ReplicaSet/DaemonSet pods),
`rerun_cronjob` (allowlisted CronJobs, Job `<cronjob>-dr-<ts>` exactly from the jobTemplate), `delete_failed_job`
(only after a newer success; its last 80 log lines are saved in the incident first). StatefulSet pods need
approval; restarts in protected namespaces and anything RBAC or admission refuses (403/422) go to a person.
One action per target per 6 h (a pod's target is its Deployment, DaemonSet or StatefulSet), three per run,
every target re-read right before acting. A run has 900 s: no new Claude call after 540 s, the report is sent by
840 s; whatever fails after the state is read, the report still goes out with the state and the error, and the
Job exits non-zero. Each run starts with a
dry-run canary Job the admission policy must refuse; otherwise nothing is written and a critical finding says so.

Incidents without a tier-1 fix (or still there after it) are diagnosed by Claude (sonnet, no tools, inputs
scrubbed of secrets and wrapped in `<untrusted>`; one call per incident per 12 h, 8 a day). Its actions are
kept only when typed and aimed at the incident's target or owner, and always need approval. The hub keeps the
incidents (open → fixing / awaiting_approval / needs_human → resolved after 2 clean runs of the check that
found it; a run where that check failed does not count), asks again for an action once its last approval is
closed, marks an approval dispatched 10 min without a result as `unknown` (its target counts as acted), posts one Slack thread
per incident in #agents, and takes `批准`, `批准 N`, `拒绝`, `忽略` as exact replies in that thread from
`SLACK_ALLOWED_USERS` only. The dashboard's 基础设施 → 巡检 tab reads `GET /api/doctor` and approves by id + hash.

Phase 2, the hosts (`agents/doctor_hosts.py`, homelab develop.md §24 第 2 阶段):

- Check `hosts` (Prometheus `PROMETHEUS_URL`, read only): filesystems ≥ 90 % (warning) / ≥ 95 % (critical) on the
  node-exporter jobs of `host_fs_jobs` (real, writable filesystems only; `*-roaming` jobs never count), targets
  down 10 min (a guest in `host_guests` gets a `pve_guest_start` proposal, which says when a guest it `needs` is
  down too; a TargetDown alert for those jobs counts as this check's), the pve02 heartbeat's textfile metric
  older than 20 min or missing while pve02 is up, and the hourly SSH access probe failed or older than 3 h.
- A NotReady node in `lima_nodes` for 10 min gets a `lima_restart` proposal.
- Host actions `pve_guest_start`, `lima_restart`, `host_service_restart`: always approval (never tier 1),
  never in report mode, run only by `doctor-approvals`, at most one per host per run. The hub (it mounts
  `doctor-config` too) and the playbook check them against `hosts`, `host_guests`, `lima_nodes` and
  `host_services`. They run as `ssh … <user>@<ip> <verb> <arg>` (argv, no shell, 120 s) with the key of Secret
  `doctor-ssh` into the forced command `doctor-hostaction` on the host (homelab `hosts/doctor-hostaction/`):
  exit 0 ok, 3 refused by the host (a person looks), 2 rejected, else failed; a timeout is `unknown`.
  `lima_restart` re-reads its node first and does nothing when it is Ready. Output (last 4 KB, scrubbed) goes
  to the incident log. Without the Secret every host action fails with "host actions are not installed".
- Once an hour (the hub keeps the time) `doctor-approvals` runs `ping` on every host and reports it to
  `POST /api/internal/doctor/host-access`.
- The watchdog escalates once when the doctor's last finished check run (overview `doctor.last_check`) is
  older than 150 min (right after a rollout, without it: the hub's last report time; with neither: no alert).
- Review fixes (2026-12-12):
  - `doctor-approvals` has its own token `DOCTOR_APPROVALS_TOKEN` (Secret `internal`, homelab
    the configured deployment procedure), good only for its state, `/done` and `host-access`;
    `DOCTOR_TOKEN` no longer opens those routes.
  - The hub re-reads `/etc/doctor/doctor.json` when the file changes (no restart); one that does not parse turns
    host actions off and is logged.
  - An approved host action not handed out within 60 min of its approval expires (the thread says so). A
    repeated `/done` is acknowledged and ignored; "节点已恢复，未执行" is recorded as `skipped` (⏭️).
  - Down targets: every non-roaming `host-*` job and `pve-hosts`, one finding per IP (its jobs in the evidence);
    TargetDown counts as the hosts check's only when Prometheus is configured and that check ran fine in the
    same run (it runs before the Alertmanager check). A down Proxmox host carries its down guests in its own
    finding and nothing proposes starting them. No proposal for a host whose last access probe failed.
  - Filesystems: non-finite or non-positive sizes are skipped, ZFS is one finding per pool, plain `fuse`
    (pmxcfs) is skipped. Before setup, "host actions are not installed" is one note, not a warning per host.
  - The pve02 heartbeat's `homelab_heartbeat_webhook_missing` / `homelab_heartbeat_post_failed` = 1 are warnings.

## Who can talk to it (Slack)

- `SLACK_ALLOWED_USERS` in `deploy/config.yaml` (ConfigMap `agents-config`): comma-separated Slack user ids.
  When set, only those users' messages become events; anyone else gets one polite "not authorised"
  reply per day and is logged with their user id. When empty, every member of the workspace can start
  tasks (workers run with `--dangerously-skip-permissions`), and the hub logs a warning at startup.
- Messages from other workspaces (Slack Connect, `user_team` ≠ our team) are always ignored.
- The dashboard is reached only through the dashboard's own login.

## Card benefit reminders (Slack)

`agents/benefits.py`: every Friday at 22:00 America/New_York the hub posts one message to
`SLACK_BENEFITS_CHANNEL` with the card credits not used yet this period, offers already added to a card and
not used, and new offers that could be added (the first 10, the rest counted). Data and writes live in
Demo Finance API: the hub calls only its service port
`FB_SERVICE_URL` (`http://finance.example.invalid:8081`, `Authorization: Bearer FB_SERVICE_TOKEN`), never the rest of
its API. Buttons: 「已使用」 records the credit's remaining amount or marks the offer used, 「已加到卡上」 marks a
new offer added; the line is then replaced by `✅ … · @user` (`chat.update`). Presses arrive as Socket Mode
`interactive` envelopes (interactivity on in `slack-app-manifest.yaml`); they are acked at once and handled
on their own thread. Only `SLACK_ALLOWED_USERS` may press (unset = nobody). Every string from Demo Finance API
is escaped (offer titles come from third-party pages). The posted day is kept in the store
(`config.benefits_last_posted`), so a restart does not post twice; a failed post is retried every 10 minutes
until midnight. Off unless the channel and the token are set (logged at startup).

## Spend alerts and the weekly spend review (Slack)

`agents/spend.py`, same channel, token and allowed users as the benefit reminders (`SLACK_SPEND_CHANNEL`
overrides the channel). Every 15 minutes the hub asks Demo Finance API for new card alerts worth a message
(`GET /service/v1/spend-alerts/pending`: duplicates, fees and interest, trial conversions, new
subscriptions, price rises, unusual amounts of $250+ at 5x the usual, about purchases in the last 14 days;
Demo Finance API decides), posts one message each with 「忽略」 / 「不可疑」, then reports them posted
(`POST .../notified`) so each goes out once. At most 20 per poll; a failed post marks only what went out.
A press calls `POST .../status` and replaces the buttons with `✅ … · @user`. Fridays at 22:00
America/New_York it also posts the weekly review (`GET /service/v1/spend-review`): spending by card and
category, purchases another card would have earned more on, which card to use per category, open fees
and subscriptions (`config.spend_review_last_posted`), and **cheaper alternatives**: Claude (sonnet, no
tools, the subscription token) gets this week's merchants with category, counts and amounts (no card or
account details) and suggests what could be replaced by something cheaper, with an estimated monthly saving.
Its answer is kept only for merchants from the list and plausible numbers; if Claude fails, the review still
goes out with a note. The review runs on its own thread so the hub loop never waits on Claude. Bank merchant
names and Claude's text are escaped like offer titles.

## Monthly spending advice

`agents/advisor.py`. Once a month, from 09:00 America/New_York on the 1st (or on any later day of a month
that has no report yet, e.g. after the hub was down), the hub fetches `GET /service/v1/spend-advice/dataset`: up to 36 months of
card spending summed per month, category and merchant, with subscriptions and fees marked (totals only: no
single transactions, card numbers, ids or places). Claude (`SPEND_ADVICE_MODEL`,
default opus, no tools, the subscription token) writes a report in Chinese: every realistic cut with its
monthly saving, a target budget per category, observations and questions. The hub repairs small slips (savings
above the current cost, unknown categories), then `POST /service/v1/spend-advice/report`; Demo Finance API
validates it strictly, and a rejection is sent back to Claude once with the failing fields. The dashboard's 消费建议
page shows the newest report; a short summary goes to the spend channel when Slack is set up. Runs in its own
thread; a failure tries again an hour later, at most 3 runs a month (`config.spend_advice_runs`;
`config.spend_advice_last_month` marks the month as done). Needs
only `FB_SERVICE_TOKEN`.

## Mac executor (phase 2, D9)

A worker can ask for a job on the user's MacBook by adding `"mac": [{"capability", "params"}]` to its
status line; the harness (not the model) queues it with the hub and waits (state `waiting`, silent).
`mac-executor/executor.py` runs on the Mac under launchd, connects out to
`https://agents.dev.example.com/api/executor/*` (internal gateway, LAN/VPN only; nothing else is routed
there and the hub answers 404 to anything else that comes that way), claims one job at a time by lease
(heartbeat every 30 s, lease 120 s; a lost lease puts the job back in order, 3 losses = failed), and
keeps results on disk until the hub has them (results are idempotent by job id). Offline = jobs wait.

| Capability | Params (validated by the hub and again on the Mac, `agents/capabilities.py`) | Does |
| --- | --- | --- |
| `transcribe` | `url` (https YouTube) or `path` (absolute, under ~ or /Volumes), with `VCONVERT_HOME` defaulting to `~/demo-video-project` | the convert-vedio skill's loop unattended (status → services/import/retry/wait/notes); notes by local Claude (no Bash, no web) |
| `obsidian_read` | `vault` (a folder under `OBSIDIAN_ROOT` (defaults to `~/DemoVault`) containing `.obsidian/`), `path` (relative) | reads anywhere in the vault; symlinks out are refused |
| `obsidian_write` | `vault`, `path`, `content`, `mode` create/overwrite/append | writes .md/.txt/.canvas/.json only under `<vault>/Agents/` |
| `claude_task` | `prompt`, `untrusted` (third-party text, wrapped), `timeout_min` 1–60, `model` | `claude -p` in an isolated job directory: tools Read/Grep/Glob/Edit/Write/WebFetch/WebSearch, `dontAsk`, reads and writes only in the workdir, user settings not loaded, secrets paths denied |
| `file_report` | `title`, `markdown` | markdown → HTML (raw HTML escaped, CSP none) → Chrome PDF → scp to `REPORTS_HOST` → `NN title.pdf` under `REPORTS_DIR` (default `~/reports`) (next number, never overwrites) |

On the executor host, configure its credentials and run `mac-executor/install.sh` (launchd agent
`org.example.homelab-agents-executor`, log `~/Library/Logs/homelab-agents-executor.log`).

## Speculative execution (phase 2, D6)

Everything happens on Forgejo (`git.dev.example.com`, the primary for these repos since 2026-11-07); the
hub never writes to GitHub, which is only a push mirror and deletes branches made there. The hub polls
new issues in `SPECULATIVE_REPOS` every 5 minutes as the bot user `agents-bot` (Secret `forgejo`, key
`FORGEJO_TOKEN`, hub only; made by homelab `scripts/setup_agents_forgejo.py`). Gate: issues newer than
the first poll, not PRs, not bots (`agents-bot`, `renovate`), opened by the owner or a repo collaborator
(Forgejo has no author_association, so the hub asks the collaborators API). `SPECULATIVE_MODE`
(`deploy/config.yaml`): `observe` records what it would take (dashboard), `on` starts a speculative task.
The worker gets a tarball of the default branch from the hub (it never sees the token), and the harness
requires: baseline tests pass; the change adds a test and a fix; the new test fails without the fix and
everything passes with it; ≤5 files, ≤200 lines, nothing under `.github/`, `.githooks/`, `deploy/`,
`terraform/`. Only then the hub re-checks against Forgejo's copy and makes one commit on a new branch
`agents/issue-N-tT` (contents API; every update carries the file's sha at the base commit, so a moved
branch makes Forgejo refuse instead of silently reverting someone's change) and opens a `WIP:` pull
request (Forgejo's draft marker) with the sandbox's test output, and the Router announces it in
#agents. The hub re-checks size and paths, not the tests: the proof runs in the worker pod, so it
guards against mistakes, not against a manipulated worker. Review and run the tests before removing
`WIP:`. Everything else stays silent (dashboard only). Nothing is merged or applied. Test commands per
repo are in `agents/github.py`; the worker image has python3 and git only, so star-monitor (`go test`)
cannot pass the baseline and is always dropped.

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
login), then Forgejo Actions (`.forgejo/workflows/ci.yml`) test → image
`git.dev.example.com/yimin12/homelab-agents:sha-<commit>` → Trivy → deploy bump; Forgejo's push webhook
makes Argo CD (app `agents`) sync `deploy/`. Workers run the hub's own image.

The primary repository is `https://git.dev.example.com/yimin12/homelab-agents` (Forgejo in the homelab).
GitHub is a push mirror of all branches (Actions off). Forgejo's push mirror deletes every GitHub
branch that Forgejo lacks, so draft-PR branches the hub pushes to GitHub for a Forgejo-primary repo
(this one, homelab-k3s, homelab-dashboard, star-monitor) disappear on the next sync. Never push or
merge on GitHub; speculative execution needs Forgejo support in the hub before it can target these repos.

## Secrets (namespace agents; all also in Vault, Vaultwarden, ~/.homelab)

| Secret | Keys | Made by (homelab `scripts/`) |
| --- | --- | --- |
| `claude` | `CLAUDE_CODE_OAUTH_TOKEN` | `save_agents_claude_token.py` (from `claude setup-token`) |
| `slack` | `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` | `save_agents_slack.py` (app from `slack-app-manifest.yaml`) |
| Hub, workers, watchdog and executor | Configure separate credentials appropriate to each role. | Provision credentials for the target deployment. |
| `forgejo` | `FORGEJO_TOKEN` (bot `agents-bot` on git.dev.example.com: write collaborator on the 4 repos; scopes write:repository, read:issue, read:user) | `setup_agents_forgejo.py` |
| `ghcr-pull` | image pull | `save_ghcr_pull.py --namespace agents` |
| `financial-brain-service` | `FB_SERVICE_TOKEN` (hub only; same value as the configured finance service token) | configure the token issued by the finance service |

## Context index (ctxdb, develop.md 30)

A second image from this repo (`ctxdb/Dockerfile` → `git.dev.example.com/yimin12/homelab-agents-context`, deployed
by Argo CD app `context` from `deploy-context/`): Postgres + pgvector index of every host's agent context —
subagents, skills, CLAUDE.md / AGENTS.md, memories, and the system prompts in `agents/*.py` (read-only, host
`cluster`). **The files on the hosts are the master copy**; the index is rebuilt by re-syncing.

| Piece | Where |
| --- | --- |
| kinds, secret blocking, token estimates (shared with the hosts) | `ctxdb/model.py` |
| store (Postgres; in-memory twin for tests) | `ctxdb/store.py` |
| HTTP: `/api/sync/*` (hosts), `/api/admin/*` (dashboard), `/mcp` | `ctxdb/server.py`, `ctxdb/mcp.py` |
| host daemon: scan → manifest → upload → apply queued edits (backup first, conflict on a changed file) | `ctxsync/ctxsync.py`, `ctxsync/install.sh` |

MCP for Claude Code on a host with ctxsync installed (read-only tools `search_context`, `get_context`,
`list_context`; the token comes from the header helper, not from the config):

```
claude mcp add-json --scope user homelab-context \
  '{"type":"http","url":"https://context.dev.example.com/mcp","headersHelper":"~/.local/share/ctxsync/mcp-headers.sh"}'
```

**Skill advisor** (`ctxdb/advisor.py`, `POST /api/admin/ask {question}`, the dashboard's 问 skill box): the catalog is
every skill (deduped by name, the mbp copy preferred, descriptions cut to 240 chars) plus the tools of the newest
`~/agent-skills/tools.json` item (kind `tools`, read-only, indexed by ctxsync). The local model (`OLLAMA_URL`, default
`http://192.168.10.61:11434`, `qwen3.5`, JSON-schema output, 60 s) answers `{summary, picks[{tool, skill, how, fit}], gaps}`;
the catalog goes in as untrusted `<catalog>` data and picks naming anything not in it are dropped. If Ollama is
unreachable, slow or invalid, Claude Haiku (`claude-haiku-5-5`) answers the same schema, only when `ANTHROPIC_API_KEY` is
set (Secret `context/anthropic`, optional). Otherwise 503 with the top 5 semantic-search `candidates`. At most two asks
run at once (429 beyond). Logs say which model answered, why it fell back and how long it took, never the question.

`PG_TEST_DSN=postgresql://… python3 -m unittest tests.test_ctxdb` runs the store suite against a real pgvector too.
