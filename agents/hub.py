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
  For the watchdog (header X-Watchdog-Token = WATCHDOG_TOKEN):
  GET  /api/internal/overview                        active tasks with recent steps (watchdog input)
  POST /api/internal/escalations                     {"task_id", "verdict", "reason"} from the watchdog

Background loop (every second): Router round -> start/reap workers -> post outbox to Slack.
"""
import http.server
import json
import os
import socketserver
import sys
import threading
import time
import traceback
import urllib.parse

from . import channels, launcher as launchers, router
from .llm import FatalLLMError
from .safety import same, task_token
from .store import FINAL, STATES, Store

DATA = os.environ.get("DATA_DIR", "/data")
DASHBOARD_TOKEN = os.environ.get("DASHBOARD_TOKEN", "")
WORKER_SECRET = os.environ.get("WORKER_SECRET", "")    # per-task worker tokens are derived from it
WATCHDOG_TOKEN = os.environ.get("WATCHDOG_TOKEN", "")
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
        for step in (lambda: launchers.reconcile(self.store, self.launcher), self.post_slack if self.slack else None):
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
        self.store.log_step(tid, f"worker:{tid}", f"step {body.get('step')}: {state}", _s(body.get("note"))[:300])
        changed = state != t["state"] or attention != (t["attention"] or "")
        if changed and channels.worth_notifying(state, attention):
            # A report for the Router to relay (only it talks to people).
            self.store.post_event(f"task:{tid}", f"worker:{tid}", "report",
                                  f"[{state}] task {tid} 「{t['title']}」: {summary}" + (f"\nattention: {attention}" if attention else ""))
        return {"ok": True}

    def snapshot(self):
        tasks = self.store.rows("SELECT id,title,status,state,attention,summary,model,step,ts,updated,origin_thread "
                                "FROM tasks ORDER BY id DESC LIMIT 100")
        out = self.store.rows("SELECT id,ts,sender,thread,text,task_id FROM outbox ORDER BY id DESC LIMIT 50")
        return {"ok": True, "at": int(time.time()), "tasks": tasks, "outbox": out,
                "router_error": self.store.cfg("router_error"),
                "counts": {s: sum(1 for t in tasks if t["state"] == s) for s in STATES}}


HUB = None


def slack_escape(text):
    """Slack control sequences (<!channel>, <!here>, <@U..>, <http://..|label>) only work through < and >.
    Our messages are plain text, so escape them: model text cannot ping everyone or disguise a link."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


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
        if path == "/healthz":
            return self.send(200, b"ok", "text/plain")
        parts = path.strip("/").split("/")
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

    # -- worker / watchdog API -------------------------------------------------------------------
    def internal(self, method, p):
        """Watchdog routes need the watchdog token; task routes need the token of exactly that task, so a
        worker that leaks its token (prompt injection) can only touch its own task."""
        s = HUB.store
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
            return self.send(200, {"now": time.time(), "tasks": tasks})
        if method == "POST" and p == ["escalations"]:
            b = self.body()
            tid = int(b.get("task_id") or 0)
            if not s.one("SELECT id FROM tasks WHERE id=?", (tid,)):
                return self.send(400, {"error": "unknown task"})
            s.log_step(tid, "watchdog", f"verdict {b.get('verdict')}", (b.get("reason") or "")[:300])
            s.post_event(f"task:{tid}", "watchdog", "escalation",
                         f"watchdog: task {tid} looks {b.get('verdict')}: {(b.get('reason') or '')[:300]}")
            return self.send(200, {"ok": True})
        if len(p) >= 2 and p[0] == "tasks" and _id(p[1]) is not None:
            tid = int(p[1])
            t = s.one("SELECT id,title,spec,model,status,state FROM tasks WHERE id=?", (tid,))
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
