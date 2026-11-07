"""Jobs bound to an executor outside the cluster (D9: the hub stores, the Mac computes).

A worker asks for a named capability (agents/capabilities.py); the job waits in the hub until the
executor claims it. Claims are leases: the executor must heartbeat the job, or the lease runs out and
the job goes back to the queue (in its original order) for the next claim. An executor that is offline
simply claims nothing, so its jobs wait; when it comes back it runs them oldest first, one at a time.
Results are idempotent by job id: a result posted twice (lost response, retry after restart) is stored
once. Everything here runs in the hub, on the store."""
import json
import secrets
import time

from . import capabilities

LEASE = 120           # seconds a claim lasts without a heartbeat
MAX_ATTEMPTS = 3      # claims that ran out (executor died mid-job) before the job counts as failed
ONLINE_WITHIN = 90    # an executor seen this recently is online
MAX_RESULT = 300_000  # bytes of JSON stored per result
FINAL = ("done", "failed", "cancelled")


class Conflict(Exception):
    """The job is leased to someone else."""


def submit(store, executor, capability, params, task_id=None):
    params = capabilities.validate(capability, params)  # ParamError -> caller answers 400
    return store.x("INSERT INTO exec_jobs(ts,executor,capability,params,task_id) VALUES(?,?,?,?,?)",
                   (time.time(), executor, capability, json.dumps(params, ensure_ascii=False), task_id)).lastrowid


SEEN_EVERY = 30  # seconds; last_seen is rewritten at most this often (every write wakes the dashboard stream)


def seen(store, name, capabilities_=None, version=None):
    caps_json = json.dumps(capabilities_) if isinstance(capabilities_, list) else None
    ver = (version or None) and str(version)[:40]
    row = store.one("SELECT last_seen, version, capabilities FROM executors WHERE name=?", (name,))
    if (row and row["last_seen"] and time.time() - row["last_seen"] < SEEN_EVERY
            and (ver is None or ver == row["version"]) and (caps_json is None or caps_json == row["capabilities"])):
        return
    store.x("INSERT INTO executors(name,last_seen,version,capabilities) VALUES(?,?,?,?) ON CONFLICT(name) DO UPDATE "
            "SET last_seen=excluded.last_seen, version=COALESCE(excluded.version, version), "
            "capabilities=COALESCE(excluded.capabilities, capabilities)",
            (name, time.time(), ver, caps_json))


def reap(store, now=None):
    """Claims whose lease ran out go back to the queue; after MAX_ATTEMPTS they fail."""
    now = now or time.time()
    n = 0
    with store.tx():
        for j in store.rows("SELECT id, attempts FROM exec_jobs WHERE status='claimed' AND lease_until < ?", (now,)):
            if j["attempts"] >= MAX_ATTEMPTS:
                store.x("UPDATE exec_jobs SET status='failed', finished_ts=?, lease=NULL, "
                        "error='the executor lost this job (no heartbeat) too many times' WHERE id=?", (now, j["id"]))
            else:
                # Keep the lease: an executor that was only asleep can take the job back with it (heartbeat).
                store.x("UPDATE exec_jobs SET status='queued', lease_until=NULL WHERE id=?", (j["id"],))
            n += 1
    return n


def claim(store, executor, caps=None):
    """Oldest queued job for this executor (that it can run). One job at a time per executor: while it
    holds a live lease it gets nothing new, so jobs run strictly in order."""
    reap(store)
    now = time.time()
    with store.tx():
        if store.one("SELECT id FROM exec_jobs WHERE executor=? AND status='claimed'", (executor,)):
            return None
        for j in store.rows("SELECT * FROM exec_jobs WHERE executor=? AND status='queued' ORDER BY id", (executor,)):
            if caps is not None and j["capability"] not in caps:
                continue  # an older daemon without this capability: leave it for one that has it
            lease = secrets.token_urlsafe(16)
            store.x("UPDATE exec_jobs SET status='claimed', lease=?, lease_until=?, attempts=attempts+1, claimed_ts=? "
                    "WHERE id=?", (lease, now + LEASE, now, j["id"]))
            return {"id": j["id"], "capability": j["capability"], "params": json.loads(j["params"]),
                    "lease": lease, "lease_seconds": LEASE, "attempt": j["attempts"] + 1}
    return None


def _held(store, job_id, lease):
    j = store.one("SELECT * FROM exec_jobs WHERE id=?", (job_id,))
    if not j:
        return None
    if j["status"] in FINAL:
        return j
    # claimed: the current lease; queued: the lease it held before it ran out (never claimed: none matches)
    if not lease or j["lease"] != lease:
        raise Conflict()
    return j


def heartbeat(store, job_id, lease):
    """Extend the lease. -> {"ok", "cancel"}; cancel=True tells the executor to stop the job."""
    with store.tx():
        j = _held(store, job_id, lease)
        if not j:
            return {"ok": False, "cancel": True}
        if j["status"] in FINAL:
            return {"ok": False, "cancel": True}
        # claimed: extend. queued with our old lease: the lease ran out while the executor slept but nobody
        # else claimed it, so the job is still ours - take it back instead of killing a running job.
        store.x("UPDATE exec_jobs SET status='claimed', lease_until=? WHERE id=?", (time.time() + LEASE, job_id))
        return {"ok": True, "cancel": False}


def finish(store, job_id, lease, ok, exit_status=None, result=None, error=None):
    """Store a result once. A repeat of the same job's result is acknowledged without change, so the
    executor can retry posting until it gets an answer."""
    with store.tx():
        j = _held(store, job_id, lease)
        if not j:
            return {"ok": False, "error": "unknown job"}
        if j["status"] in FINAL:
            return {"ok": True, "duplicate": True}
        body = json.dumps(result if isinstance(result, dict) else {}, ensure_ascii=False)
        if len(body.encode()) > MAX_RESULT:
            body = json.dumps({"truncated": True, "summary": str((result or {}).get("summary", ""))[:2000]},
                              ensure_ascii=False)
        store.x("UPDATE exec_jobs SET status=?, finished_ts=?, exit_status=?, result=?, error=?, lease=NULL, "
                "lease_until=NULL WHERE id=?",
                ("done" if ok else "failed", time.time(), exit_status if isinstance(exit_status, int) else None,
                 body, (str(error)[:2000] if error else None), job_id))
        return {"ok": True}


def cancel_for_task(store, task_id):
    return store.x("UPDATE exec_jobs SET status='cancelled', finished_ts=?, lease=NULL WHERE task_id=? AND "
                   "status IN ('queued','claimed')", (time.time(), task_id)).rowcount


def public(j):
    out = {k: j[k] for k in ("id", "ts", "executor", "capability", "task_id", "status", "attempts", "claimed_ts",
                             "finished_ts", "exit_status", "error")}
    try:
        res = json.loads(j["result"] or "{}")
    except ValueError:
        res = {}
    out["summary"] = str(res.get("summary", ""))[:600]
    out["paths"] = res.get("paths", [])[:20] if isinstance(res.get("paths"), list) else []
    return out


def for_task(store, task_id):
    rows = store.rows("SELECT * FROM exec_jobs WHERE task_id=? ORDER BY id", (task_id,))
    for r in rows:
        r["params"] = json.loads(r["params"] or "{}")
        r["result"] = json.loads(r["result"] or "null")
        r.pop("lease", None)
    return rows


def status(store):
    now = time.time()
    exs = store.rows("SELECT name,last_seen,version,capabilities FROM executors ORDER BY name")
    for e in exs:
        e["online"] = bool(e["last_seen"] and now - e["last_seen"] < ONLINE_WITHIN)
        e["capabilities"] = json.loads(e["capabilities"] or "[]")
        e["queued"] = store.one("SELECT COUNT(*) n FROM exec_jobs WHERE executor=? AND status='queued'", (e["name"],))["n"]
    jobs = [public(j) for j in store.rows("SELECT * FROM exec_jobs ORDER BY id DESC LIMIT 30")]
    return {"executors": exs, "exec_jobs": jobs}
