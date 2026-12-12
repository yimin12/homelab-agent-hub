"""The hub: one always-on process that owns the state store and runs the Router loop (D1).

HTTP (internal only, port 8080):
  GET  /healthz
  For the dashboard (header X-Agents-Token = DASHBOARD_TOKEN; X-Agents-User names the person):
  POST /api/messages              {"text"}           a message to the Router
  POST /api/tasks/<id>/messages   {"text"}           a follow-up straight to a running task (D4)
  GET  /api/tasks                                    task list
  GET  /api/tasks/<id>                               task, recent steps
  GET  /api/tasks/<id>/report                        the worker's REPORT.md
  GET  /api/outbox                                   messages for people (newest first)
  GET  /api/snapshot                                 tasks + outbox + counts in one answer
  GET  /api/stream                                   SSE: event "agents" with a snapshot on every change
  For a worker (header X-Worker-Token = HMAC(WORKER_SECRET, task id): valid for that one task only):
  GET  /api/internal/tasks/<id>                      task + unacknowledged follow-ups
  GET  /api/internal/tasks/<id>/followups?after=N    unacknowledged follow-ups with delivery id > N
  POST /api/internal/tasks/<id>/checkpoint           state, summary, attention, report, step, ack=[ids]
  GET  /api/internal/tasks/<id>/exec                 this task's Mac executor jobs (with results)
  POST /api/internal/tasks/<id>/exec                 {"capability", "params"} queue a job for the Mac (D9)
  GET  /api/internal/tasks/<id>/repo                 speculative task: tarball of the repo's default branch
  POST /api/internal/tasks/<id>/proposal             speculative task: {"changes", "summary", "tests"} ->
                                                     the hub re-checks the thresholds and opens a DRAFT PR
  For the watchdog (header X-Watchdog-Token = WATCHDOG_TOKEN):
  GET  /api/internal/overview                        active tasks with recent steps (watchdog input), and
                                                     doctor.last_check (when the doctor last finished a check run)
                                                     and doctor.last_run (when the hub last got any doctor report)
  POST /api/internal/escalations                     {"task_id", "verdict", "reason"} from the watchdog, or
                                                     {"doctor_stale": last_check, "reason"} (once per stale episode)

  For the doctor check CronJob (header X-Doctor-Token = DOCTOR_TOKEN; agents/doctor.py, agents/doctor_hub.py):
  GET  /api/internal/doctor/state                    state blob, open incidents (lease of the hourly run)
  POST /api/internal/doctor/report                   {"run", "findings", "actions", "state"}
  For the doctor-approvals CronJob (header X-Doctor-Token = DOCTOR_APPROVALS_TOKEN; only these three):
  GET  /api/internal/doctor/state?task=approvals     approved actions to execute (each handed out once)
  POST /api/internal/doctor/approvals/<id>/done      {"ok", "result", "forbidden", "keys", "unknown", "skipped", "log"}
  POST /api/internal/doctor/host-access              {"results": {host: {ok, error}}} (hourly SSH probe)
  For the dashboard (X-Agents-Token, as above):
  GET  /api/doctor                                   last run, open + last-7-day incidents, pending approvals
  POST /api/doctor/approvals/<id>/approve|reject     {"operator", "hash"} (hash required to approve)

  For the Mac executor (header X-Executor-Token = EXECUTOR_TOKEN; the only paths the internal gateway
  forwards, from agents.dev.example.com):
  POST /api/executor/heartbeat                       {"name", "capabilities", "version"}
  POST /api/executor/claim                           {"name", "capabilities", "wait"} long-poll -> {"job"}
  POST /api/executor/jobs/<id>/heartbeat             {"lease"} -> {"ok", "cancel"}
  POST /api/executor/jobs/<id>/result                {"lease", "ok", "exit_status", "result", "error"}
  Requests that came through the gateway (it sets X-Agents-Via: gateway) reach nothing else.

Background loop (every second): Router round -> start/reap workers -> executor leases -> Forgejo issues
(D6, every few minutes) -> post outbox to Slack -> the weekly card-benefit reminder (agents/benefits.py)
-> spend alerts and the weekly spend review (agents/spend.py) -> the monthly spending advice
(agents/advisor.py).
"""
import http.server
import json
import os
import re
import socketserver
import sys
import threading
import time
import traceback
import urllib.parse

from . import advisor, benefits, capabilities, channels, doctor_hub, execq, github, launcher as launchers, router, spend
from .llm import FatalLLMError
from .safety import same, task_token
from .store import FINAL, STATES, Store

DATA = os.environ.get("DATA_DIR", "/data")
DASHBOARD_TOKEN = os.environ.get("DASHBOARD_TOKEN", "")
WORKER_SECRET = os.environ.get("WORKER_SECRET", "")    # per-task worker tokens are derived from it
WATCHDOG_TOKEN = os.environ.get("WATCHDOG_TOKEN", "")
DOCTOR_TOKEN = os.environ.get("DOCTOR_TOKEN", "")  # the doctor CronJob (agents/doctor.py); unset = doctor routes closed
# the doctor-approvals CronJob: only the routes in doctor_approvals_route(); DOCTOR_TOKEN cannot use those
DOCTOR_APPROVALS_TOKEN = os.environ.get("DOCTOR_APPROVALS_TOKEN", "")
DOCTOR_CHANNEL = os.environ.get("DOCTOR_SLACK_CHANNEL", "") or os.environ.get("SLACK_NOTIFY_CHANNEL", "")  # #agents
EXECUTOR_TOKEN = os.environ.get("EXECUTOR_TOKEN", "")
FORGEJO_TOKEN = os.environ.get("FORGEJO_TOKEN", "")  # D6, bot user agents-bot on git.dev.example.com
SPECULATIVE_MODE = os.environ.get("SPECULATIVE_MODE", "observe")  # off | observe | on
SPECULATIVE_POLL = int(os.environ.get("SPECULATIVE_POLL_SECONDS", "300"))
TOKEN_WARN_DAYS = 14
SLACK_NOTIFY_CHANNEL = os.environ.get("SLACK_NOTIFY_CHANNEL", "")  # where speculative PRs are announced
MAX_OPEN_EXEC_JOBS = 10  # per task
DENIED = "抱歉，你没有权限使用这个 agent 系统。Sorry, you are not authorised to use this agent system."
SLACK_MAX_ATTEMPTS = 8  # with backoff 5s·2^n that is about 20 minutes before a message counts as failed
REPORTS = os.path.join(DATA, "reports")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, file=sys.stderr, flush=True)


class Hub:
    def __init__(self, store, launcher, slack=None, llm=None, allowed=None):
        self.store, self.launcher, self.slack = store, launcher, slack
        self.allowed = allowed  # Slack user ids allowed to talk to the agents; None = everyone in the workspace
        self.llm = llm
        self.router_pause_until = 0
        self.router_failures = 0
        self.gh = github.Client(FORGEJO_TOKEN) if FORGEJO_TOKEN else None
        self.gh_next = 0
        self.benefits = None  # benefits.Reminders when configured (build())
        self.spend = None  # spend.SpendAlerts when configured (build())
        self.advisor = None  # advisor.SpendAdvisor when configured (build())
        self.doctor = None  # doctor_hub.Doctor (build())
        # A hub that died mid-round left its batch claimed; nobody else will ever finish it.
        n = router.release(store)
        if n:
            log(f"returned {n} claimed events to the queue")

    # -- loop --------------------------------------------------------------------------------------
    def tick(self):
        """Router, workers and Slack each get their own try: a failure in one never stops the others."""
        if time.time() >= self.router_pause_until:
            try:
                router.round_(self.store, **({"llm": self.llm} if self.llm else {}))
                self.router_failures = 0
                self.store.set_cfg("router_error", None) if self.store.cfg("router_error") else None
            except FatalLLMError as err:
                # Login or quota trouble: say so on the dashboard and back off instead of hammering.
                self.store.set_cfg("router_error", str(err)[:300])
                self.router_pause_until = time.time() + 300
                log("router paused:", str(err)[:120])
            except Exception as err:  # noqa: BLE001 - unusable answer or a bug: back off, the batch was released
                self.router_failures += 1
                self.router_pause_until = time.time() + min(300, 5 * 2 ** (self.router_failures - 1))
                self.store.set_cfg("router_error", f"{type(err).__name__}: {str(err)[:200]}")
                log(f"router round failed ({self.router_failures}x):", type(err).__name__, str(err)[:120])
                if not isinstance(err, (router.UnusableAnswer, router.ModelUnavailable)):
                    traceback.print_exc()
        for step in (lambda: launchers.reconcile(self.store, self.launcher), lambda: execq.reap(self.store),
                     self.poll_github, self.post_slack if self.slack else None,
                     self.benefits.tick if self.benefits else None, self.spend.tick if self.spend else None,
                     self.advisor.tick if self.advisor else None, self.doctor.tick if self.doctor else None):
            if step is None:
                continue
            try:
                step()
            except Exception:  # noqa: BLE001 - keep the other steps going, log the bug
                traceback.print_exc()

    def loop(self):
        while True:
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - keep the hub alive, log the bug
                traceback.print_exc()
            time.sleep(1)

    def poll_github(self):
        """D6: new issues -> speculative tasks (mode on) or a record of what would happen (observe)."""
        if not self.gh or SPECULATIVE_MODE == "off" or time.time() < self.gh_next:
            return
        self.gh_next = time.time() + SPECULATIVE_POLL
        n = github.poll(self.store, self.gh, SPECULATIVE_MODE)
        if n and SLACK_NOTIFY_CHANNEL:
            for t in self.store.rows("SELECT id FROM tasks WHERE kind='speculative' AND origin_thread IS NULL"):
                self.store.save_task(t["id"], origin_thread=f"slack:{SLACK_NOTIFY_CHANNEL}:")
        if n:
            log(f"forgejo: {n} new speculative task(s)")

    def propose(self, t, body):
        """A speculative worker's fix -> a draft PR, only if every threshold holds here too."""
        meta = json.loads(t.get("meta") or "{}")
        if t.get("kind") != "speculative" or not self.gh:
            return 400, {"ok": False, "problems": ["not a speculative task, or Forgejo is not configured"]}
        if meta.get("pr_url"):
            return 200, {"ok": True, "pr_url": meta["pr_url"], "duplicate": True}
        if not meta.get("base_sha"):
            return 400, {"ok": False, "problems": ["the repo was never fetched"]}
        tests = body.get("tests") if isinstance(body.get("tests"), dict) else {}
        if not (tests.get("reproduced") is True and tests.get("passed") is True):
            return 400, {"ok": False, "problems": ["the harness did not report reproduced + passing tests"]}
        changes = body.get("changes")
        pre = github.check_changes(changes, {})
        if pre and not all("lines changed" in p for p in pre):
            return 400, {"ok": False, "problems": pre}
        originals = {c["path"]: self.gh.file_at(meta["repo"], c["path"], meta["base_sha"]) for c in changes}
        probs = github.check_changes(changes, originals)
        if probs:
            return 400, {"ok": False, "problems": probs}
        branch = f"{github.BRANCH_PREFIX}{meta['issue']}-t{t['id']}"
        summary = channels.clean(_s(body.get("summary")), limit=300)
        pr_body = (f"Refs #{meta['issue']}\n\nDraft opened by homelab-agents speculative execution (task {t['id']}). "
                   f"The issue was reproduced by a new failing test, which passes with this change; "
                   f"`{meta.get('test')}` passes.\n\n**Summary (model-written):** {summary}\n\n"
                   f"<details><summary>Test output from the worker sandbox (re-run it yourself: the hub only "
                   f"re-checks the size limits, not the tests)</summary>\n\nWithout the fix:\n{fence(tests.get('before'))}\n"
                   f"With the fix:\n{fence(tests.get('after'))}\n</details>\n\n"
                   "Review before merging. Nothing has been applied anywhere.")
        url = self.gh.open_draft_pr(meta["repo"], meta["base_branch"], meta["base_sha"], branch, changes,
                                    f"Fix #{meta['issue']}: {_s(body.get('title'))[:60] or t['title'][7:70]}", pr_body)
        meta["pr_url"] = url
        self.store.save_task(t["id"], meta=json.dumps(meta))
        self.store.log_step(t["id"], "hub", "draft-pr", url)
        return 200, {"ok": True, "pr_url": url}

    def repo_tarball(self, t):
        meta = json.loads(t.get("meta") or "{}")
        if t.get("kind") != "speculative" or not self.gh:
            return None
        if not meta.get("base_sha"):
            meta["base_branch"], meta["base_sha"] = self.gh.default_branch(meta["repo"])
            self.store.save_task(t["id"], meta=json.dumps(meta))
        return self.gh.tarball(meta["repo"], meta["base_sha"])

    def post_slack(self):
        """Post due outbox messages. A failure only delays that message (exponential backoff); after
        SLACK_MAX_ATTEMPTS it is marked failed, so one bad message (channel_not_found) never blocks the rest."""
        from .slack import thread_target
        now = time.time()
        for m in self.store.rows("SELECT * FROM outbox WHERE thread LIKE 'slack:%' AND posted NOT LIKE '%slack%' "
                                 "AND COALESCE(next_try,0) <= ? ORDER BY id LIMIT 10", (now,)):
            target = thread_target(m["thread"])
            try:
                ts = self.slack.post(target[0], slack_escape(m["text"]), target[1]) if target else None
                self.store.x("UPDATE outbox SET posted=?, error=NULL WHERE id=?",
                             (json.dumps({"slack": ts or "skip"}), m["id"]))
            except Exception as err:  # noqa: BLE001
                n = (m.get("attempts") or 0) + 1
                msg = f"{type(err).__name__}: {str(err)[:200]}"
                if n >= SLACK_MAX_ATTEMPTS:
                    self.store.x("UPDATE outbox SET attempts=?, error=?, posted=? WHERE id=?",
                                 (n, msg, json.dumps({"slack": "failed"}), m["id"]))
                    log(f"slack post {m['id']} failed for good:", msg[:120])
                else:
                    self.store.x("UPDATE outbox SET attempts=?, error=?, next_try=? WHERE id=?",
                                 (n, msg, now + 5 * 2 ** (n - 1), m["id"]))
                    log(f"slack post {m['id']} failed (attempt {n}):", msg[:120])

    def slack_event(self, thread, sender, text, meta):
        """A Slack message. Slack may deliver the same message more than once (retries when our ack was
        late, reconnects); (channel, ts) identifies it, so later copies are dropped."""
        from .slack import dedupe_key
        if self.doctor and self.doctor.is_reply(meta, text):
            # 批准 / 拒绝 / 忽略 in a doctor incident's thread: the doctor's, never the Router's. It checks the
            # allowlist itself (an unset list allows nobody here).
            with self.store.tx():
                fresh = self.store.first_seen(dedupe_key(meta))
            if fresh:
                self.doctor.slack_command(meta, text)
            return None
        with self.store.tx():  # the seen-mark and the event commit together, or neither does
            if not self.store.first_seen(dedupe_key(meta)):
                log("slack: duplicate dropped", f"(retry {meta.get('retry_attempt', 0)})")
                return None
            user = meta.get("user") or sender.split(":", 1)[-1]
            if self.allowed is not None and user not in self.allowed:
                log(f"slack: message from user {user} ignored (not in SLACK_ALLOWED_USERS)")
                if self.store.first_seen(f"denied:{user}:{time.strftime('%Y-%m-%d')}"):  # at most once a day
                    self.store.add_outbox(DENIED, thread, sender="hub")
                return None
            return self.store.post_event(thread, sender, "user", text, meta)

    # -- checkpoints from workers ------------------------------------------------------------------
    def checkpoint(self, tid, body):
        t = self.store.one("SELECT * FROM tasks WHERE id=?", (tid,))
        if not t:
            return None
        if isinstance(body.get("ack"), list):
            self.store.ack_deliveries(tid, body["ack"])
        state = body.get("state") if body.get("state") in STATES else "progress"
        summary = channels.clean(_s(body.get("summary")), limit=400)[:600]
        attention = _s(body.get("attention")).strip()[:600]
        if body.get("report") and isinstance(body["report"], str):
            os.makedirs(REPORTS, exist_ok=True)
            with open(os.path.join(REPORTS, f"{tid}.md"), "w", encoding="utf8") as f:
                f.write(body["report"][:200_000])
        status = t["status"]
        if state in FINAL:
            status = "done" if state == "ready" else state
        self.store.save_task(tid, state=state, summary=summary, attention=attention or None,
                             step=int(body.get("step") or t["step"]), status=status)
        if state in ("ready", "failed", "dropped", "blocked"):
            # The worker stops here: Mac jobs it never collected must not run later (no duplicate PDFs).
            n = execq.cancel_for_task(self.store, tid)
            if n:
                self.store.log_step(tid, "hub", "exec-cancelled", f"{n} Mac job(s)")
        self.store.log_step(tid, f"worker:{tid}", f"step {body.get('step')}: {state}", _s(body.get("note"))[:300])
        changed = state != t["state"] or attention != (t["attention"] or "")
        if t.get("kind") == "speculative":
            # D6: silent unless a draft PR was opened (the dashboard shows every result).
            pr = json.loads(t.get("meta") or "{}").get("pr_url")
            if changed and state == "ready" and pr:
                self.store.post_event(f"task:{tid}", f"worker:{tid}", "report",
                                      f"[ready] speculative task {tid} 「{t['title']}」 opened a draft PR: {pr}\n{summary}")
            return {"ok": True}
        if changed and channels.worth_notifying(state, attention):
            # A report for the Router to relay (only it talks to people).
            self.store.post_event(f"task:{tid}", f"worker:{tid}", "report",
                                  f"[{state}] task {tid} 「{t['title']}」: {summary}" + (f"\nattention: {attention}" if attention else ""))
        return {"ok": True}

    def snapshot(self):
        tasks = self.store.rows("SELECT id,title,status,state,attention,summary,model,step,ts,updated,origin_thread,"
                                "kind,meta FROM tasks ORDER BY id DESC LIMIT 100")
        for t in tasks:
            m = json.loads(t.pop("meta") or "{}")
            t["pr_url"], t["issue_url"] = m.get("pr_url"), m.get("issue_url")
        out = self.store.rows("SELECT id,ts,sender,thread,text,task_id FROM outbox ORDER BY id DESC LIMIT 50")
        return {"ok": True, "at": int(time.time()), "tasks": tasks, "outbox": out, **execq.status(self.store),
                "speculative": {"mode": SPECULATIVE_MODE if self.gh else "off", "repos": github.configured_repos(),
                                "issues": self.store.cfg("gh_issues", [])[:20],
                                "token_expires": int(self.gh.expires) if self.gh and self.gh.expires else None},
                "router_error": self.store.cfg("router_error"),
                "counts": {s: sum(1 for t in tasks if t["state"] == s) for s in STATES}}


HUB = None


def slack_escape(text):
    """Slack control sequences (<!channel>, <!here>, <@U..>, <http://..|label>) only work through < and >.
    Our messages are plain text, so escape them: model text cannot ping everyone or disguise a link."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def fence(text):
    """Test output as a markdown code block that the output itself cannot close."""
    return "```text\n" + _s(text)[-1500:].replace("```", "'''") + "\n```"


def _s(v):
    return v if isinstance(v, str) else ""


def _id(s):
    """A path segment that is a task id (ASCII digits only: '²'.isdigit() is True but int() fails)."""
    return int(s) if s.isascii() and s.isdigit() and len(s) < 12 else None


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "homelab-agents"
    sys_version = ""
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def send(self, code, obj, ctype="application/json"):
        body = obj if isinstance(obj, bytes) else json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _tok(self, header, want):
        return same(self.headers.get(header), want)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n < 0 or n > 1_000_000:
            raise ValueError("bad length")
        b = json.loads(self.rfile.read(n) or b"{}")
        if not isinstance(b, dict):
            raise ValueError("body must be a JSON object")
        return b

    def route(self, method):
        path = self.path.split("?")[0].rstrip("/")
        parts = path.strip("/").split("/")
        if self.headers.get("X-Agents-Via") and not path.startswith("/api/executor/"):
            # Came in through the internal gateway: only the executor API is reachable that way.
            return self.send(404, {"error": "not found"})
        if path == "/healthz":
            return self.send(200, b"ok", "text/plain")
        if path.startswith("/api/executor/"):
            if not self._tok("X-Executor-Token", EXECUTOR_TOKEN):
                self.close_connection = True
                return self.send(401, {"error": "unauthorized"})
            return self.executor(method, parts[2:])
        if path.startswith("/api/internal/"):
            return self.internal(method, parts[2:])
        if path.startswith("/api/"):
            if not self._tok("X-Agents-Token", DASHBOARD_TOKEN):
                return self.send(401, {"error": "unauthorized"})
            return self.public(method, parts[1:])
        return self.send(404, {"error": "not found"})

    def do_GET(self):
        self.route("GET")

    def do_POST(self):
        try:
            self.route("POST")
        except (ValueError, TypeError):
            self.close_connection = True  # the body may be unread
            self.send(400, {"error": "bad request"})

    # -- dashboard API ---------------------------------------------------------------------------
    def public(self, method, p):
        s = HUB.store
        user = (self.headers.get("X-Agents-User") or "dashboard")[:64]
        if p and p[0] == "doctor":
            return self.doctor_public(method, p[1:])
        if method == "POST" and p == ["messages"]:
            text = (self.body().get("text") or "").strip()[:8000]
            if not text:
                return self.send(400, {"error": "empty"})
            eid = s.post_event("dashboard", f"dashboard:{user}", "user", text)
            return self.send(200, {"ok": True, "event": eid})
        if method == "POST" and len(p) == 3 and p[0] == "tasks" and p[2] == "messages" and _id(p[1]) is not None:
            text = (self.body().get("text") or "").strip()[:8000]
            if not text or not s.one("SELECT id FROM tasks WHERE id=?", (int(p[1]),)):
                return self.send(400, {"error": "bad request"})
            eid = s.post_event(f"task:{p[1]}", f"dashboard:{user}", "user", text)
            return self.send(200, {"ok": True, "event": eid})
        if method != "GET":
            return self.send(405, {"error": "method"})
        if p == ["snapshot"]:
            return self.send(200, HUB.snapshot())
        if p == ["tasks"]:
            return self.send(200, HUB.snapshot()["tasks"])
        if len(p) == 2 and p[0] == "tasks" and _id(p[1]) is not None:
            t = s.one("SELECT * FROM tasks WHERE id=?", (int(p[1]),))
            if not t:
                return self.send(404, {"error": "not found"})
            t["steps"] = s.rows("SELECT ts,actor,step,note FROM steplog WHERE task_id=? ORDER BY id DESC LIMIT 50", (t["id"],))
            t["exec_jobs"] = [execq.public(j) for j in s.rows("SELECT * FROM exec_jobs WHERE task_id=? ORDER BY id", (t["id"],))]
            m = json.loads(t.pop("meta", None) or "{}")
            t["pr_url"], t["issue_url"] = m.get("pr_url"), m.get("issue_url")
            t["has_report"] = os.path.exists(os.path.join(REPORTS, f"{t['id']}.md"))
            return self.send(200, t)
        if len(p) == 3 and p[0] == "tasks" and p[2] == "report" and _id(p[1]) is not None:
            f = os.path.join(REPORTS, f"{int(p[1])}.md")
            if not os.path.exists(f):
                return self.send(404, {"error": "no report"})
            with open(f, "rb") as fh:
                return self.send(200, fh.read(), "text/markdown; charset=utf-8")
        if p == ["outbox"]:
            return self.send(200, HUB.snapshot()["outbox"])
        if p == ["stream"]:
            return self.stream()
        return self.send(404, {"error": "not found"})

    def doctor_public(self, method, p):
        d = HUB.doctor
        if method == "GET" and p == []:
            return self.send(200, d.view())
        if method == "POST" and len(p) == 3 and p[0] == "approvals" and _id(p[1]) is not None and p[2] in ("approve", "reject"):
            b = self.body()
            op = b.get("operator")
            if not isinstance(op, str) or not op.strip():
                return self.send(400, {"ok": False, "error": "operator required"})
            code, out = d.decide(int(p[1]), p[2], op.strip()[:64], via="dashboard", hash_=b.get("hash"))
            return self.send(code, out)
        return self.send(404, {"error": "not found"})

    def stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        seen = -1
        try:
            self.wfile.write(b"retry: 3000\n\n")
            last_ping = time.time()
            while True:
                v = HUB.store.version
                if v != seen:
                    seen = v
                    data = json.dumps(HUB.snapshot(), ensure_ascii=False, separators=(",", ":")).encode()
                    self.wfile.write(b"event: agents\ndata: " + data + b"\n\n")
                    self.wfile.flush()
                elif time.time() - last_ping > 20:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    last_ping = time.time()
                time.sleep(0.5)
        except (BrokenPipeError, ConnectionResetError, OSError):
            self.close_connection = True

    # -- Mac executor API (D9) --------------------------------------------------------------------
    def executor(self, method, p):
        s = HUB.store
        if method != "POST":
            return self.send(405, {"error": "method"})
        b = self.body()
        if p in (["heartbeat"], ["claim"]):
            name = b.get("name")
            if not (isinstance(name, str) and re.fullmatch(r"[a-z0-9-]{1,32}", name)):
                return self.send(400, {"error": "bad executor name"})
            caps = b.get("capabilities")
            caps = [c for c in caps if c in capabilities.SPECS] if isinstance(caps, list) else None
            execq.seen(s, name, caps, b.get("version"))
            if p == ["heartbeat"]:
                return self.send(200, {"ok": True, "now": time.time()})
            wait = b.get("wait", 0)
            end = time.time() + (min(25, max(0, wait)) if isinstance(wait, (int, float)) else 0)
            while True:
                job = execq.claim(s, name, caps)
                if job or time.time() >= end:
                    if job:
                        log(f"executor {name} claimed job {job['id']} ({job['capability']})")
                    return self.send(200, {"job": job})
                time.sleep(1)
                execq.seen(s, name)
        if len(p) == 3 and p[0] == "jobs" and _id(p[1]) is not None and p[2] in ("heartbeat", "result"):
            lease = b.get("lease") if isinstance(b.get("lease"), str) else ""
            try:
                if p[2] == "heartbeat":
                    return self.send(200, execq.heartbeat(s, int(p[1]), lease))
                r = execq.finish(s, int(p[1]), lease, b.get("ok") is True, b.get("exit_status"),
                                 b.get("result"), b.get("error"))
                return self.send(200 if r["ok"] else 404, r)
            except execq.Conflict:
                return self.send(409, {"error": "job is leased to another claim"})
        return self.send(404, {"error": "not found"})

    # -- worker / watchdog API -------------------------------------------------------------------
    def internal(self, method, p):
        """Watchdog routes need the watchdog token; task routes need the token of exactly that task, so a
        worker that leaks its token (prompt injection) can only touch its own task."""
        s = HUB.store
        if p and p[0] == "doctor":
            want = DOCTOR_APPROVALS_TOKEN if self.doctor_approvals_route(method, p[1:]) else DOCTOR_TOKEN
            if not (want and self._tok("X-Doctor-Token", want)):
                return self.send(401, {"error": "unauthorized"})
            return self.doctor_internal(method, p[1:])
        if p in (["overview"], ["escalations"]):
            if not self._tok("X-Watchdog-Token", WATCHDOG_TOKEN):
                return self.send(401, {"error": "unauthorized"})
        elif len(p) >= 2 and p[0] == "tasks" and _id(p[1]) is not None:
            if not (WORKER_SECRET and self._tok("X-Worker-Token", task_token(WORKER_SECRET, int(p[1])))):
                return self.send(401, {"error": "unauthorized"})
        else:
            return self.send(401, {"error": "unauthorized"})
        if method == "GET" and p == ["overview"]:
            tasks = s.rows("SELECT id,title,spec,status,state,attention,summary,step,updated FROM tasks WHERE status='running'")
            for t in tasks:
                t["steps"] = s.rows("SELECT ts,actor,step,note FROM steplog WHERE task_id=? ORDER BY id DESC LIMIT 15", (t["id"],))
            last_run = s.cfg("doctor_last_run")
            return self.send(200, {"now": time.time(), "tasks": tasks, "doctor": {
                "last_check": s.cfg("doctor_last_check"),
                "last_run": last_run.get("received") if isinstance(last_run, dict) else None}})
        if method == "POST" and p == ["escalations"]:
            b = self.body()
            if "doctor_stale" in b and "task_id" not in b:
                # the doctor stopped finishing check runs: one escalation per stale episode (keyed by its last run)
                last = b.get("doctor_stale") if isinstance(b.get("doctor_stale"), (int, float)) else None
                with s.tx():
                    if s.cfg("doctor_stale_escalated", "none") == last:
                        return self.send(200, {"ok": True, "duplicate": True})
                    s.set_cfg("doctor_stale_escalated", last)
                s.post_event(f"slack:{DOCTOR_CHANNEL}:" if DOCTOR_CHANNEL else "dashboard", "watchdog", "escalation",
                             f"watchdog: doctor looks stopped: {str(b.get('reason') or '')[:300]}")
                return self.send(200, {"ok": True})
            tid = int(b.get("task_id") or 0)
            if not s.one("SELECT id FROM tasks WHERE id=?", (tid,)):
                return self.send(400, {"error": "unknown task"})
            s.log_step(tid, "watchdog", f"verdict {b.get('verdict')}", (b.get("reason") or "")[:300])
            s.post_event(f"task:{tid}", "watchdog", "escalation",
                         f"watchdog: task {tid} looks {b.get('verdict')}: {(b.get('reason') or '')[:300]}")
            return self.send(200, {"ok": True})
        if len(p) >= 2 and p[0] == "tasks" and _id(p[1]) is not None:
            tid = int(p[1])
            t = s.one("SELECT id,title,spec,model,status,state,kind,meta FROM tasks WHERE id=?", (tid,))
            if t:
                m = json.loads(t.pop("meta") or "{}")
                t["test"] = m.get("test") if t["kind"] == "speculative" else None
            if not t:
                return self.send(404, {"error": "not found"})
            if method == "GET" and len(p) == 2:
                return self.send(200, {"task": t, "followups": s.pending_deliveries(tid)})
            if method == "GET" and p[2:] == ["followups"]:
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                after = (q.get("after") or ["0"])[0]
                after = int(after) if after.isascii() and after.isdigit() and len(after) < 12 else 0
                return self.send(200, {"followups": s.pending_deliveries(tid, after)})
            if method == "POST" and p[2:] == ["checkpoint"]:
                return self.send(200, HUB.checkpoint(tid, self.body()))
            if p[2:] == ["exec"] and t["kind"] == "speculative":
                # driven by untrusted issue text: never reaches the Mac
                return self.send(403, {"error": "speculative tasks cannot use the Mac executor"})
            if p[2:] == ["exec"] and method == "GET":
                return self.send(200, {"jobs": execq.for_task(s, tid)})
            if p[2:] == ["exec"] and method == "POST":
                b = self.body()
                n = s.one("SELECT COUNT(*) n FROM exec_jobs WHERE task_id=? AND status IN ('queued','claimed')", (tid,))["n"]
                if n >= MAX_OPEN_EXEC_JOBS:
                    return self.send(429, {"error": "too many open executor jobs for this task"})
                try:
                    jid = execq.submit(s, "mac", b.get("capability"), b.get("params"), tid)
                except capabilities.ParamError as err:
                    return self.send(400, {"error": str(err)})
                s.log_step(tid, f"worker:{tid}", "exec-request", f"job {jid}: {b.get('capability')}")
                return self.send(200, {"ok": True, "job": jid})
            full = s.one("SELECT * FROM tasks WHERE id=?", (tid,))
            if p[2:] == ["repo"] and method == "GET":
                try:
                    data = HUB.repo_tarball(full)
                except github.GitHubError as err:
                    return self.send(502, {"error": str(err)})
                return self.send(200, data, "application/gzip") if data else self.send(400, {"error": "not speculative"})
            if p[2:] == ["proposal"] and method == "POST":
                try:
                    code, out = HUB.propose(full, self.body())
                except github.GitHubError as err:
                    code, out = 502, {"ok": False, "problems": [str(err)]}
                return self.send(code, out)
        return self.send(404, {"error": "not found"})


    def doctor_approvals_route(self, method, p):
        """The doctor-approvals task's routes (DOCTOR_APPROVALS_TOKEN only): its state, /done, host-access."""
        if method == "GET" and p == ["state"]:
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            return q.get("task") == ["approvals"]
        return method == "POST" and (p == ["host-access"] or (len(p) == 3 and p[0] == "approvals" and p[2] == "done"))

    def doctor_internal(self, method, p):
        d = HUB.doctor
        if method == "GET" and p == ["state"]:
            q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            return self.send(200, d.state_for_doctor(task="approvals" if q.get("task") == ["approvals"] else "check"))
        if method == "POST" and p == ["report"]:
            return self.send(200, d.report(self.body()))
        if method == "POST" and p == ["host-access"]:
            code, out = d.host_access(self.body())
            return self.send(code, out)
        if method == "POST" and len(p) == 3 and p[0] == "approvals" and _id(p[1]) is not None and p[2] == "done":
            code, out = d.approval_done(int(p[1]), self.body())
            return self.send(code, out)
        return self.send(404, {"error": "not found"})


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def build(store_path=None, launcher=None, llm=None):
    global HUB
    os.makedirs(DATA, exist_ok=True)
    store = Store(store_path or os.path.join(DATA, "state.db"))
    slack = None
    bot, app = os.environ.get("SLACK_BOT_TOKEN"), os.environ.get("SLACK_APP_TOKEN")
    if launcher is None:
        launcher = launchers.LocalLauncher() if os.environ.get("LAUNCHER") == "local" else launchers.K8sLauncher()
    allowed = {u.strip() for u in os.environ.get("SLACK_ALLOWED_USERS", "").split(",") if u.strip()} or None
    HUB = Hub(store, launcher, llm=llm, allowed=allowed)
    if bot and app:
        if allowed is None:
            log("WARNING: SLACK_ALLOWED_USERS is not set: every member of the Slack workspace can start tasks")
        else:
            log(f"slack: {len(allowed)} allowed user(s)")
        from .slack import SocketMode
        slack = SocketMode(app, bot, HUB.slack_event, log=log)
        HUB.slack = slack
    HUB.benefits = benefits.Reminders.from_env(store, slack, allowed, log=log)
    HUB.spend = spend.SpendAlerts.from_env(store, slack, allowed, log=log)
    HUB.advisor = advisor.SpendAdvisor.from_env(store, slack, log=log)
    HUB.doctor = doctor_hub.Doctor(store, slack, allowed, DOCTOR_CHANNEL, log=log)
    handlers = [h.interactive for h in (HUB.benefits, HUB.spend) if h]
    if handlers:
        # Each handler returns None for a button that is not its own.
        slack.on_interactive = lambda payload: next((r for h in handlers if (r := h(payload)) is not None), None)
    return HUB


def main():
    if not (DASHBOARD_TOKEN and WORKER_SECRET and WATCHDOG_TOKEN):
        sys.exit("DASHBOARD_TOKEN, WORKER_SECRET and WATCHDOG_TOKEN must be set")
    hub = build()
    threading.Thread(target=hub.loop, daemon=True).start()
    if hub.slack:
        threading.Thread(target=hub.slack.run_forever, daemon=True).start()
    port = int(os.environ.get("PORT", "8080"))
    log(f"homelab-agents hub on :{port} (data {DATA}, slack {'on' if hub.slack else 'off'})")
    Server(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
