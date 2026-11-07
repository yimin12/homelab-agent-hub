"""SQLite state store (WAL). The hub process is the only writer; workers and the watchdog talk to the
hub over HTTP. Tables follow superagent-mini (research report 02), trimmed to what phase 1 uses."""
import json
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS config(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts REAL, thread TEXT, sender TEXT, kind TEXT,
    text TEXT, meta TEXT DEFAULT '{}', status TEXT DEFAULT 'pending', handled_ts REAL, batch_id INT, note TEXT);
CREATE TABLE IF NOT EXISTS deliveries(id INTEGER PRIMARY KEY, event_id INT, task_id INT, ts REAL,
    consumed INT DEFAULT 0, consumed_ts REAL, UNIQUE(event_id, task_id));
CREATE TABLE IF NOT EXISTS tasks(id INTEGER PRIMARY KEY, ts REAL, title TEXT, spec TEXT, model TEXT,
    status TEXT DEFAULT 'queued', state TEXT DEFAULT 'progress', attention TEXT, summary TEXT,
    step INT DEFAULT 0, job TEXT, origin_thread TEXT, updated REAL);
CREATE TABLE IF NOT EXISTS subscriptions(task_id INT, thread TEXT, PRIMARY KEY(task_id, thread));
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY, ts REAL, sender TEXT, reply_to INT, thread TEXT,
    text TEXT, task_id INT, posted TEXT DEFAULT '{}');
CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY, ts REAL, task_id INT, name TEXT, status TEXT,
    started REAL, ended REAL, note TEXT);
CREATE TABLE IF NOT EXISTS steplog(id INTEGER PRIMARY KEY, ts REAL, task_id INT, actor TEXT, step TEXT, note TEXT);
CREATE TABLE IF NOT EXISTS router_runs(id INTEGER PRIMARY KEY, ts REAL, n_events INT, latency REAL,
    tokens INT, cost REAL, ok INT);
CREATE TABLE IF NOT EXISTS seen(key TEXT PRIMARY KEY, ts REAL);
CREATE TABLE IF NOT EXISTS exec_jobs(id INTEGER PRIMARY KEY, ts REAL, executor TEXT, capability TEXT,
    params TEXT, task_id INT, status TEXT DEFAULT 'queued', lease TEXT, lease_until REAL, attempts INT DEFAULT 0,
    claimed_ts REAL, finished_ts REAL, exit_status INT, result TEXT, error TEXT, seen_by_task INT DEFAULT 0);
CREATE TABLE IF NOT EXISTS executors(name TEXT PRIMARY KEY, last_seen REAL, version TEXT, capabilities TEXT);
CREATE INDEX IF NOT EXISTS exec_jobs_status ON exec_jobs(executor, status);
CREATE INDEX IF NOT EXISTS events_status ON events(status);
CREATE INDEX IF NOT EXISTS steplog_task ON steplog(task_id);
"""

# Task states reported by workers (report 01 §5.1): progress waiting ready blocked failed dropped.
STATES = ("progress", "waiting", "ready", "blocked", "failed", "dropped")
FINAL = ("ready", "failed", "dropped")


class Store:
    """Thread-safe wrapper: one connection, one lock (the hub serves HTTP from several threads)."""

    def __init__(self, path):
        self.c = sqlite3.connect(path, timeout=60, isolation_level=None, check_same_thread=False)
        self.c.row_factory = sqlite3.Row
        self.c.execute("PRAGMA journal_mode=WAL")
        self.c.executescript(SCHEMA)
        self._add_columns("events", {"attempts": "INT DEFAULT 0"})
        self._add_columns("tasks", {"kind": "TEXT DEFAULT 'task'", "meta": "TEXT DEFAULT '{}'"})
        self._add_columns("outbox", {"attempts": "INT DEFAULT 0", "next_try": "REAL DEFAULT 0", "error": "TEXT"})
        self.lock = threading.RLock()
        self.version = 0  # bumped on every write; the SSE stream pushes when it changes

    def _add_columns(self, table, cols):
        """Columns added after the first release (CREATE TABLE IF NOT EXISTS does not add them)."""
        have = {r[1] for r in self.c.execute(f"PRAGMA table_info({table})")}
        for name, decl in cols.items():
            if name not in have:
                self.c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")

    def x(self, sql, args=()):
        with self.lock:
            cur = self.c.execute(sql, args)
            if cur.rowcount and not sql.lstrip().upper().startswith("SELECT"):
                self.version += 1  # only real changes wake the dashboard stream
            return cur

    def rows(self, sql, args=()):
        with self.lock:
            return [dict(r) for r in self.c.execute(sql, args).fetchall()]

    def one(self, sql, args=()):
        r = self.rows(sql, args)
        return r[0] if r else None

    def tx(self):
        return _Tx(self)

    # config ------------------------------------------------------------------------------------
    def cfg(self, key, default=None):
        r = self.one("SELECT value FROM config WHERE key=?", (key,))
        return json.loads(r["value"]) if r else default

    def set_cfg(self, key, value):
        self.x("INSERT OR REPLACE INTO config(key,value) VALUES(?,?)", (key, json.dumps(value)))

    # writes ------------------------------------------------------------------------------------
    def post_event(self, thread, sender, kind, text, meta=None):
        return self.x("INSERT INTO events(ts,thread,sender,kind,text,meta) VALUES(?,?,?,?,?,?)",
                      (time.time(), thread, sender, kind, text, json.dumps(meta or {}))).lastrowid

    def first_seen(self, key):
        """True the first time a key is seen (de-duplicates external deliveries, e.g. Slack retries)."""
        with self.lock:
            if self.c.execute("INSERT OR IGNORE INTO seen(key,ts) VALUES(?,?)", (key, time.time())).rowcount:
                self.c.execute("DELETE FROM seen WHERE ts < ?", (time.time() - 7 * 86400,))
                return True
            return False

    def log_step(self, task_id, actor, step, note=""):
        self.x("INSERT INTO steplog(ts,task_id,actor,step,note) VALUES(?,?,?,?,?)",
               (time.time(), task_id, actor, step, (note or "")[:2000]))

    def save_task(self, tid, **kw):
        kw["updated"] = time.time()
        sets = ",".join(f"{k}=?" for k in kw)
        self.x(f"UPDATE tasks SET {sets} WHERE id=?", (*kw.values(), tid))

    def add_outbox(self, text, thread, reply_to=None, task_id=None, sender="router"):
        return self.x("INSERT INTO outbox(ts,sender,reply_to,thread,text,task_id) VALUES(?,?,?,?,?,?)",
                      (time.time(), sender, reply_to, thread, text, task_id)).lastrowid

    def route_subscriptions(self):
        """Deterministic, model-free delivery (D4): events on a thread some task subscribes to go straight
        to those tasks and never reach the Router. A worker's own posts are not echoed back to it."""
        n = 0
        live = "SELECT s.task_id FROM subscriptions s JOIN tasks t ON t.id=s.task_id WHERE s.thread=? " \
               "AND t.status IN ('queued','running')"  # finished tasks no longer take messages
        evs = [e for e in self.rows("SELECT id, thread, sender FROM events WHERE status='pending' AND kind IN "
                                    "('user','followup')") if self.rows(live, (e["thread"],))]
        for e in evs:
            with self.tx():
                for s in self.rows(live, (e["thread"],)):
                    if e["sender"] == f"worker:{s['task_id']}":
                        continue
                    self.x("INSERT OR IGNORE INTO deliveries(event_id,task_id,ts) VALUES(?,?,?)",
                           (e["id"], s["task_id"], time.time()))
                self.x("UPDATE events SET status='delivered', handled_ts=?, note='thread' WHERE id=?",
                       (time.time(), e["id"]))
            n += 1
        return n

    def pending_deliveries(self, task_id, after=0):
        """Follow-ups for a task not yet acknowledged, with delivery id > after. Reading does not consume
        them: if the answer to the worker is lost, the next read returns them again."""
        return self.rows("SELECT d.id, e.sender, e.text, e.thread FROM deliveries d JOIN events e ON e.id=d.event_id "
                         "WHERE d.task_id=? AND d.consumed=0 AND d.id>? ORDER BY d.id", (task_id, int(after or 0)))

    def ack_deliveries(self, task_id, ids):
        """The worker processed these follow-ups (they were in a model call that succeeded)."""
        ids = [int(i) for i in ids or [] if str(i).isascii() and str(i).isdigit()][:500]
        n = 0
        with self.tx():
            for i in ids:
                n += self.x("UPDATE deliveries SET consumed=1, consumed_ts=? WHERE id=? AND task_id=? AND consumed=0",
                            (time.time(), i, task_id)).rowcount
        return n


class _Tx:
    def __init__(self, s):
        self.s = s

    def __enter__(self):
        self.s.lock.acquire()
        self.s.c.execute("BEGIN IMMEDIATE")
        return self.s

    def __exit__(self, et, ev, tb):
        try:
            self.s.c.execute("ROLLBACK" if et else "COMMIT")
        finally:
            self.s.lock.release()
        return False
