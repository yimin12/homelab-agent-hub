"""The hub's side of the homelab doctor (agents/doctor.py): incidents, approvals, the doctor state, Slack.

Incident lifecycle: open -> fixing | awaiting_approval | needs_human -> resolved (its finding absent on 2
consecutive runs in which the check that produces it ran fine: a run whose check failed leaves the incident as
it is). An incident that comes back within 6 h of being resolved is re-opened (same Slack thread); later it is
a new incident.

Approvals are bound to (incident, action JSON hash), single use, and expire 24 h after they were asked for.
The dashboard approves by id + hash; in Slack the owner replies in the incident's thread with exactly
`批准`, `批准 2`, `拒绝` or `忽略` (mute the incident 24 h), and only users in SLACK_ALLOWED_USERS count.
Approved actions are picked up by the CronJob doctor-approvals (every 5 minutes, DOCTOR_TASK=approvals); the hub
itself starts nothing in the cluster and needs no Kubernetes permission for the doctor. A dispatched approval
without a result after 10 minutes becomes `unknown`: it may have run, so its targets count as acted (6 h) and
the thread says so. Approval statuses: pending -> approved -> dispatched -> done | failed | unknown | skipped
(the doctor did not run it: e.g. the Lima node was Ready again); also
rejected, expired, obsolete (the incident resolved). An action is asked about again only when no approval of
it is still pending, approved or dispatched.

Host actions (agents/doctor_hosts.py) are checked here against doctor-config's allowlists (the ConfigMap is
mounted into the hub too, and re-read whenever the file changes: a projected ConfigMap update swaps a
symlink, so the resolved file is stat()ed; a file that does not parse turns host actions off and is logged)
when they are asked about, approved and handed out; at most one per host is handed out per approvals run, and
an approved host action not handed out within HOST_APPROVED_TTL (60 min) of its approval expires instead. Once an hour the approvals run is told to probe SSH access to the hosts
(POST /api/internal/doctor/host-access); the check run gets the results for its hosts check.

Slack (#agents): one thread per incident: when it opens (what, where, diagnosis or why none, what was done),
after each action, when approval is needed, when resolved. Never raw logs; healthy runs post nothing."""
import hashlib
import json
import os
import re
import time

from . import doctor_checks as checks
from . import doctor_hosts as hosts
from . import doctor_playbook as pb

NS = os.environ.get("AGENTS_NAMESPACE", "agents")
REOPEN_WITHIN = 6 * 3600
APPROVAL_TTL = 24 * 3600
REJECT_QUIET = 24 * 3600  # a rejected action is not asked about again for this long (user, 2026-12-11)
MUTE = 24 * 3600
CLEAN_RUNS = 2
# Routine cleanup (user, 2026-12-11): the first live run opened 10 Slack threads for stale failed Jobs. These
# stay on the dashboard; Slack hears about them only when the cleanup fails or a person is needed.
QUIET_CHECKS = {"stale_jobs"}
LEASE = 900  # a doctor check run holds the hub for at most its Job deadline
RECENT = 7 * 86400
UNKNOWN_AFTER = 600  # a dispatched approval without /done for this long: its result is unknown
ACTED_TTL = 6 * 3600  # the playbook's per-target limit (doctor_playbook.PER_TARGET)
MSG_TTL = 30 * 86400
OPEN_APPROVAL = ("pending", "approved", "dispatched")
# findings whose check name is not the check that produces them (doctor_checks.run_all, agents/doctor.py)
PRODUCED_BY = {"restarts": "pods", "stale_jobs": "cronjobs"}
MAX_ATTEMPTS = 48  # Slack retries, backoff capped at 30 min: about a day before a notice counts as failed
STATUSES = ("open", "fixing", "awaiting_approval", "needs_human", "resolved")
HOST_PROBE_EVERY = 3600
HOST_APPROVED_TTL = 3600  # an approved host action older than this at hand-out expires (the situation moved on)

SCHEMA = """
CREATE TABLE IF NOT EXISTS doctor_incidents(id INTEGER PRIMARY KEY, fp TEXT, check_name TEXT, severity TEXT, ns TEXT,
    kind TEXT, name TEXT, summary TEXT, status TEXT, opened REAL, updated REAL, resolved REAL, last_seen REAL,
    clean_runs INT DEFAULT 0, reopened INT DEFAULT 0, channel TEXT, thread_ts TEXT, muted_until REAL DEFAULT 0,
    diagnosis TEXT, confidence REAL, diagnosis_error TEXT, manual_steps TEXT DEFAULT '[]', notes TEXT DEFAULT '[]',
    actions TEXT DEFAULT '[]', logs TEXT DEFAULT '[]', evidence TEXT DEFAULT '{}');
CREATE INDEX IF NOT EXISTS doctor_incidents_fp ON doctor_incidents(fp);
CREATE TABLE IF NOT EXISTS doctor_approvals(id INTEGER PRIMARY KEY, incident_id INT, seq INT, action TEXT, hash TEXT,
    status TEXT DEFAULT 'pending', created REAL, expires REAL, decided_by TEXT, decided_ts REAL, via TEXT,
    dispatched REAL, done_ts REAL, ok INT, result TEXT, keys TEXT DEFAULT '[]');
CREATE TABLE IF NOT EXISTS doctor_msgs(id INTEGER PRIMARY KEY, incident_id INT, ts REAL, text TEXT, posted TEXT,
    attempts INT DEFAULT 0, next_try REAL DEFAULT 0, error TEXT);
"""

REPLY = re.compile(r"^(批准)(?: ([1-9][0-9]?))?$|^(拒绝)$|^(忽略)$")
ICON = {"critical": "🔴", "warning": "🟠"}
STATUS_ZH = {"open": "待处理", "fixing": "修复中", "awaiting_approval": "等待批准", "needs_human": "需要人工", "resolved": "已恢复"}


def action_hash(action):
    return hashlib.sha256(json.dumps(action, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def parse_reply(text):
    """Exact replies only: 批准 | 批准 N | 拒绝 | 忽略 -> ("approve", N|None) | ("reject", None) | ("mute", None)."""
    m = REPLY.match((text or "").strip())
    if not m:
        return None
    if m.group(1):
        return "approve", int(m.group(2)) if m.group(2) else None
    return ("reject", None) if m.group(3) else ("mute", None)


MENTION = re.compile(r"<@[UW][A-Z0-9]{2,}>")


def esc(text):
    """Slack mrkdwn escape. A value that is exactly a user mention (<@U…>, the bot's own: the operator of a
    Slack decision) stays a mention; a mention inside other text is escaped like everything else."""
    t = str(text or "")
    if MENTION.fullmatch(t):
        return t
    return t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _j(s, default):
    try:
        v = json.loads(s) if s else default
    except ValueError:
        return default
    return v if isinstance(v, type(default)) else default


def closed_config():
    """The config the hub uses when doctor-config does not parse: the defaults, no hosts, no allowlists."""
    cfg = checks.load_config(os.devnull)
    for k in ("hosts", "host_guests", "lima_nodes", "host_services"):
        cfg[k] = {}
    return cfg


class Doctor:
    def __init__(self, store, slack=None, allowed=None, channel="", log=print, cfg=None, cfg_path=None):
        self.store, self.slack, self.allowed, self.channel, self.log = store, slack, allowed, channel, log
        # doctor-config (deploy/hub.yaml mounts it): the allowlists of the host actions, re-read when the file
        # changes (self.cfg). Unreadable = no host action is ever asked about, approved or handed out.
        self._static_cfg = cfg  # tests pass a fixed config
        self._cfg_path = cfg_path or os.environ.get("DOCTOR_CONFIG", "/etc/doctor/doctor.json")
        self._cfg_sig, self._cfg = (), {}
        store.c.executescript(SCHEMA)
        cols = {r[1] for r in store.c.execute("PRAGMA table_info(doctor_approvals)")}
        if "keys" not in cols:  # databases from before the column
            store.c.execute("ALTER TABLE doctor_approvals ADD COLUMN keys TEXT DEFAULT '[]'")

    # --- doctor-config ---------------------------------------------------------------------------------
    @property
    def cfg(self):
        if self._static_cfg is not None:
            return self._static_cfg
        try:
            real = os.path.realpath(self._cfg_path)  # ..data -> ..<timestamp>/doctor.json after a ConfigMap update
            st = os.stat(real)
            sig = (real, st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError as e:
            sig = ("missing", type(e).__name__)
        if sig != self._cfg_sig:
            self._cfg_sig = sig
            try:
                self._cfg = checks.load_config(self._cfg_path, strict=True)
                self.log(f"doctor: doctor-config loaded ({len(self._cfg.get('hosts') or {})} hosts)")
            except ValueError as e:
                self._cfg = closed_config()
                self.log(f"doctor: doctor-config unreadable, host actions off until it is fixed: {e}")
        return self._cfg

    @cfg.setter
    def cfg(self, value):
        self._static_cfg = value

    # --- helpers ---------------------------------------------------------------------------------------
    def incident(self, iid):
        return self.store.one("SELECT * FROM doctor_incidents WHERE id=?", (iid,))

    def say(self, iid, text):
        """Queue a Slack line for the incident's thread (posted by tick, in order)."""
        inc = self.incident(iid)
        if inc and inc["muted_until"] and inc["muted_until"] > time.time():
            return
        self.store.x("INSERT INTO doctor_msgs(incident_id,ts,text) VALUES(?,?,?)", (iid, time.time(), text[:3500]))

    def _push(self, iid, col, items):
        inc = self.incident(iid)
        cur = _j(inc[col], [])
        self.store.x(f"UPDATE doctor_incidents SET {col}=? WHERE id=?", (json.dumps((cur + items)[-30:], ensure_ascii=False), iid))

    def host_refused(self, a):
        """None for a kube action or an allowlisted host action, else why the hub refuses it."""
        return hosts.allowed(a, self.cfg) if pb.is_host(a) else None

    # --- doctor API ------------------------------------------------------------------------------------
    def state_for_doctor(self, now=None, task="check"):
        """check: the hourly run (holds a lease; gets the state and the open incidents). approvals: the
        5-minute run (no lease; gets up to PER_RUN approved actions, each handed out once)."""
        now = now or time.time()
        with self.store.tx():
            self.expire(now)
            self.reconcile(now)
            if task == "approvals":
                approved, busy_hosts = [], set()
                for a in self.store.rows("SELECT a.id, a.action, a.incident_id, a.decided_ts, i.fp FROM doctor_approvals a JOIN doctor_incidents i ON "
                                         "i.id=a.incident_id WHERE a.status='approved' ORDER BY a.decided_ts"):
                    if len(approved) >= pb.PER_RUN:
                        break
                    act = _j(a["action"], {})
                    n = pb.normalize(act)
                    if n and pb.is_host(n) and now - (a["decided_ts"] or 0) > HOST_APPROVED_TTL:
                        self.store.x("UPDATE doctor_approvals SET status='expired', done_ts=?, result=? WHERE id=?",
                                     (now, "批准后 60 分钟内没有执行：作废", a["id"]))
                        self.say(a["incident_id"], f"⌛ `{esc(pb.label(n))}`：批准已经超过 60 分钟还没执行，作废了；"
                                                   "情况可能已经变了，需要的话等下一次请求再批准。")
                        continue
                    if n and pb.is_host(n):
                        why = self.host_refused(n)
                        if why:  # the allowlist changed since it was approved
                            self.store.x("UPDATE doctor_approvals SET status='failed', done_ts=?, ok=0, result=? WHERE id=?",
                                         (now, f"hub 没有交出去：{why}"[:300], a["id"]))
                            self.say(a["incident_id"], f"⛔ `{esc(pb.label(n))}`：hub 没有交出去：{esc(why)}")
                            continue
                        if n["args"]["host"] in busy_hosts:
                            continue  # one host action per host per run: the next run takes it
                        busy_hosts.add(n["args"]["host"])
                    self.store.x("UPDATE doctor_approvals SET status='dispatched', dispatched=? WHERE id=?", (now, a["id"]))
                    approved.append({"id": a["id"], "action": act, "fp": a["fp"]})
                out = {"approved": approved, "now": now}
                last = self.store.cfg("doctor_host_probe_ts", 0) or 0
                if self.cfg.get("hosts") and now - last >= HOST_PROBE_EVERY:
                    self.store.set_cfg("doctor_host_probe_ts", now)
                    if not self.store.cfg("doctor_host_probe_first"):
                        self.store.set_cfg("doctor_host_probe_first", now)
                    out["probe_hosts"] = True
                return out
            lease = self.store.cfg("doctor_lease", 0) or 0
            if lease > now:
                return {"busy": True}
            self.store.set_cfg("doctor_lease", now + LEASE)
            incs = {r["fp"]: {"id": r["id"], "status": r["status"], "muted_until": r["muted_until"] or 0}
                    for r in self.store.rows("SELECT id, fp, status, muted_until FROM doctor_incidents WHERE status!='resolved'")}
            return {"state": self.store.cfg("doctor_state", {}), "incidents": incs, "now": now,
                    "host_access": self.store.cfg("doctor_host_access", {}) or {},
                    "host_probe_first": self.store.cfg("doctor_host_probe_first")}

    def host_access(self, body, now=None):
        """The approvals task's probe results {host: {ok, error}}; only hosts of doctor-config are kept."""
        now = now or time.time()
        res = body.get("results") if isinstance(body.get("results"), dict) else {}
        known = self.cfg.get("hosts") if isinstance(self.cfg.get("hosts"), dict) else {}
        with self.store.tx():
            cur = self.store.cfg("doctor_host_access", {}) or {}
            cur = {k: v for k, v in cur.items() if k in known}
            for h, r in res.items():
                if h in known and isinstance(r, dict):
                    cur[h] = {"ts": now, "ok": r.get("ok") is True, "error": str(r.get("error") or "")[:200]}
            self.store.set_cfg("doctor_host_access", cur)
        return 200, {"ok": True, "hosts": len(cur)}

    def expire(self, now):
        for a in self.store.rows("SELECT id, incident_id FROM doctor_approvals WHERE status='pending' AND expires<=?", (now,)):
            self.store.x("UPDATE doctor_approvals SET status='expired' WHERE id=?", (a["id"],))

    def _acted(self, keys, ts):
        """Record targets as acted on at ts in the doctor state (the hourly run's 6-hour limit)."""
        st = self.store.cfg("doctor_state", {}) or {}
        acted = st.setdefault("acted", {})
        for k in keys:
            acted[k] = max(int(ts), acted.get(k, 0))
        self.store.set_cfg("doctor_state", st)

    def _keys(self, a, extra=None):
        act = pb.normalize(_j(a["action"], {}))
        keys = [pb.target_key(act)] if act else []
        for k in _j(a["keys"], []) + list(extra or []):
            if isinstance(k, str) and 0 < len(k) <= 600 and k not in keys:
                keys.append(k)
        return keys

    def reconcile(self, now):
        """Dispatched approvals without a result after UNKNOWN_AFTER: `unknown`. The action may have run, so its
        targets count as acted from the dispatch time; the incident and its thread say to check."""
        for a in self.store.rows("SELECT * FROM doctor_approvals WHERE status='dispatched' AND dispatched<=?", (now - UNKNOWN_AFTER,)):
            self.store.x("UPDATE doctor_approvals SET status='unknown', done_ts=?, result=? WHERE id=?",
                         (now, "结果未知，请检查", a["id"]))
            self._acted(self._keys(a), a["dispatched"] or now)
            act = _j(a["action"], {})
            d = {"action": act, "ok": False, "unknown": True, "result": "结果未知，请检查", "ts": now, "approval_id": a["id"]}
            self._push(a["incident_id"], "actions", [self._action_entry(d, now)])
            self.say(a["incident_id"], "（已批准）" + self._action_text(d))

    def prune(self, now):
        """Slack lines older than MSG_TTL go, once they are posted (or failed for good): an unsent line never."""
        self.store.x("DELETE FROM doctor_msgs WHERE ts<? AND posted IS NOT NULL", (now - MSG_TTL,))

    def report(self, body, now=None):
        now = now or time.time()
        findings = [f for f in body.get("findings") or [] if isinstance(f, dict) and isinstance(f.get("fp"), str)]
        run = body.get("run") if isinstance(body.get("run"), dict) else {}
        seen = set()
        with self.store.tx():
            self.reconcile(now)
            for f in findings:
                seen.add(self._finding(f, now))
            for inc in self.store.rows("SELECT * FROM doctor_incidents WHERE status!='resolved'"):
                if inc["id"] in seen or not self._check_ran(inc, run):
                    continue  # still there, or its check did not run fine this time: nothing is known
                n = (inc["clean_runs"] or 0) + 1
                if n >= CLEAN_RUNS:
                    self.store.x("UPDATE doctor_incidents SET status='resolved', resolved=?, updated=?, clean_runs=? WHERE id=?",
                                 (now, now, n, inc["id"]))
                    self.store.x("UPDATE doctor_approvals SET status='obsolete' WHERE incident_id=? AND status IN ('pending','approved')",
                                 (inc["id"],))
                    if inc["check_name"] not in QUIET_CHECKS:
                        self.say(inc["id"], f"✅ 已恢复：连续 {n} 次巡检都正常。{esc(inc['summary'])}")
                else:
                    self.store.x("UPDATE doctor_incidents SET clean_runs=? WHERE id=?", (n, inc["id"]))
            if isinstance(run.get("checks"), dict) and run["checks"]:  # a run that really checked (the watchdog reads it)
                self.store.set_cfg("doctor_last_check", now)
            self.store.set_cfg("doctor_last_run", {**run, "received": now,
                                                   "open": self.store.one("SELECT COUNT(*) n FROM doctor_incidents WHERE status!='resolved'")["n"]})
            if isinstance(body.get("state"), dict):
                st = body["state"]
                # approved actions run in the other CronJob meanwhile: keep the newest per-target times of both
                acted = {**((self.store.cfg("doctor_state", {}) or {}).get("acted") or {})}
                for k, v in (st.get("acted") or {}).items():
                    if isinstance(v, (int, float)):
                        acted[k] = max(v, acted.get(k, 0))
                acted = {k: v for k, v in acted.items() if now - v < ACTED_TTL}  # older than the 6-hour limit: gone
                self.store.set_cfg("doctor_state", {**st, "acted": acted})
            self.prune(now)
            self.store.set_cfg("doctor_lease", 0)
        return {"ok": True, "incidents": len(seen)}

    @staticmethod
    def _check_ran(inc, run):
        """Whether the check that produces this incident's finding ran fine in the run ("ok" in run.checks)."""
        checks = run.get("checks") if isinstance(run.get("checks"), dict) else {}
        name = inc["check_name"] or ""
        if name == "doctor_canary":
            return run.get("canary") == "ok"
        if name == "check_error":  # the check that failed is the incident's target
            name = inc["name"] or ""
        return checks.get(PRODUCED_BY.get(name, name)) == "ok"

    def _finding(self, f, now):
        plan = f.get("plan") if isinstance(f.get("plan"), dict) else {}
        t = f.get("target") if isinstance(f.get("target"), dict) else {}
        inc = self.store.one("SELECT * FROM doctor_incidents WHERE fp=? ORDER BY id DESC LIMIT 1", (f["fp"],))
        status = plan.get("status") if plan.get("status") in STATUSES else "open"
        kind = "update"
        if inc is None or (inc["status"] == "resolved" and now - (inc["resolved"] or 0) > REOPEN_WITHIN):
            iid = self.store.x("INSERT INTO doctor_incidents(fp,opened,status) VALUES(?,?,?)", (f["fp"], now, status)).lastrowid
            kind = "open"
        else:
            iid = inc["id"]
            if inc["status"] == "resolved":
                kind = "reopen"
                self.store.x("UPDATE doctor_incidents SET reopened=reopened+1, resolved=NULL WHERE id=?", (iid,))
        cur = self.incident(iid)
        muted = plan.get("status") == "muted"
        diag = plan.get("diagnosis") if isinstance(plan.get("diagnosis"), dict) else None
        sets = {"check_name": str(f.get("check", ""))[:40], "severity": f.get("severity") if f.get("severity") in ICON else "warning",
                "ns": str(t.get("ns", ""))[:253], "kind": str(t.get("kind", ""))[:40], "name": str(t.get("name", ""))[:253],
                "summary": str(f.get("summary", ""))[:300], "last_seen": now, "updated": now, "clean_runs": 0,
                "evidence": json.dumps(f.get("evidence") or {}, ensure_ascii=False)[:20000],
                "notes": json.dumps([str(n)[:300] for n in plan.get("notes") or []][:10], ensure_ascii=False)}
        if not muted:
            sets["status"] = status
        if diag:
            sets.update(diagnosis=str(diag.get("text", ""))[:600], confidence=float(diag.get("confidence") or 0), diagnosis_error=None)
        elif plan.get("diagnosis_error"):
            sets["diagnosis_error"] = str(plan["diagnosis_error"])[:300]
        if plan.get("manual_steps"):
            sets["manual_steps"] = json.dumps([str(s)[:300] for s in plan["manual_steps"]][:8], ensure_ascii=False)
        self.store.x(f"UPDATE doctor_incidents SET {','.join(k + '=?' for k in sets)} WHERE id=?", (*sets.values(), iid))
        done = [d for d in plan.get("done") or [] if isinstance(d, dict)]
        if done:
            self._push(iid, "actions", [self._action_entry(d, now) for d in done])
            logs = [{"ts": now, "action": pb.label(d["action"]), "log": str(d["log"])[-20000:]} for d in done
                    if d.get("log") and pb.normalize(d.get("action"))]
            if logs:
                self._push(iid, "logs", logs)
        inc = self.incident(iid)
        if muted:
            return iid
        quiet = inc["check_name"] in QUIET_CHECKS
        loud = (not quiet or inc["status"] in ("needs_human", "awaiting_approval") or plan.get("fix_failed")
                or any(not d.get("ok") for d in done))
        if kind in ("open", "reopen"):
            if loud:
                self.say(iid, self._open_text(inc, plan, done, kind == "reopen"))
        else:
            # A quiet incident that turns loud has no thread yet: its first message carries the context.
            first = self._open_text(inc, plan, [], False) + "\n" if quiet and not self.store.one(
                "SELECT id FROM doctor_msgs WHERE incident_id=?", (iid,)) else ""
            for d in done:
                if not quiet or not d.get("ok"):
                    self.say(iid, first + self._action_text(d))
                    first = ""
            if plan.get("fix_failed"):
                self.say(iid, first + "⚠️ 自动修复之后问题还在，交给人处理。" + self._diag_text(inc, plan) + self._steps_text(inc))
        self._ask(iid, plan.get("proposals") or [], now, plan.get("keys"))
        return iid

    def _action_entry(self, d, now):
        a = pb.normalize(d.get("action"))
        e = {"ts": int(d.get("ts") or now), "label": pb.label(a) if a else "?", "ok": bool(d.get("ok")),
             "skipped": bool(d.get("skipped")), "forbidden": bool(d.get("forbidden")), "result": str(d.get("result", ""))[:300],
             "approval_id": d.get("approval_id")}
        if d.get("unknown"):
            e["unknown"] = True
        return e

    def _ask(self, iid, proposals, now, keys=None):
        """New approvals for actions that have none still open (pending, approved or dispatched): after one was
        done, failed, expired, obsolete or unknown, the same action is asked about again; after a rejection, only
        once REJECT_QUIET has passed (so a 拒绝 is not met by the same question every hour). One Slack
        message lists them. keys: {target_key: [6-hour keys]} from the doctor (a pod's controller owner)."""
        keys = keys if isinstance(keys, dict) else {}
        new = []
        for raw in proposals:
            a = pb.normalize(raw)
            if a is None:
                continue
            why = self.host_refused(a)
            if why:
                self.log(f"doctor: proposal {pb.label(a)} refused: {why}")
                continue
            h = action_hash(a)
            if self.store.one(f"SELECT id FROM doctor_approvals WHERE incident_id=? AND hash=? AND status IN ({','.join('?' * len(OPEN_APPROVAL))})",
                              (iid, h, *OPEN_APPROVAL)):
                continue
            if self.store.one("SELECT id FROM doctor_approvals WHERE incident_id=? AND hash=? AND status='rejected' "
                              "AND COALESCE(decided_ts, created) > ?", (iid, h, now - REJECT_QUIET)):
                continue
            ks = [k for k in keys.get(pb.target_key(a)) or [] if isinstance(k, str)][:4]
            seq = (self.store.one("SELECT MAX(seq) m FROM doctor_approvals WHERE incident_id=?", (iid,))["m"] or 0) + 1
            self.store.x("INSERT INTO doctor_approvals(incident_id,seq,action,hash,created,expires,keys) VALUES(?,?,?,?,?,?,?)",
                         (iid, seq, json.dumps(a, sort_keys=True), h, now, now + APPROVAL_TTL, json.dumps(ks)))
            new.append((seq, a))
        if new:
            lines = "\n".join(f"{seq}. `{esc(pb.label(a))}`" for seq, a in new)
            self.say(iid, f"🙋 需要你批准：\n{lines}\n回复 `批准`（全部）、`批准 N`（只批第 N 个）、`拒绝`，或 `忽略`（24 小时内不再提醒）。"
                          "24 小时内有效；批准后 5 分钟内执行（执行前会再检查一次目标）。")

    # --- texts -----------------------------------------------------------------------------------------
    def _diag_text(self, inc, plan):
        if inc["diagnosis"] and (plan.get("diagnosis") or not plan.get("diagnosis_error")):
            return f"\n诊断：{esc(inc['diagnosis'])}（把握 {int((inc['confidence'] or 0) * 100)}%）"
        if plan.get("diagnosis_error"):
            return f"\n没有诊断：{esc(plan['diagnosis_error'])}"
        return ""

    def _steps_text(self, inc):
        steps = _j(inc["manual_steps"], [])
        return ("\n需要人工：\n" + "\n".join(f"{i}. {esc(s)}" for i, s in enumerate(steps, 1))) if steps else ""

    def _action_text(self, d):
        a = pb.normalize(d.get("action"))
        mark = "✅" if d.get("ok") else ("❓" if d.get("unknown") else "⏭️" if d.get("skipped") else "⛔" if d.get("forbidden") else "❌")
        return f"{mark} `{esc(pb.label(a) if a else '?')}`：{esc(d.get('result', ''))}"

    def _open_text(self, inc, plan, done, reopen):
        head = f"{ICON.get(inc['severity'], '🟠')} *巡检{'：问题又出现了（6 小时内）' if reopen else '发现问题'}*（{inc['severity']}）\n{esc(inc['summary'])}"
        where = f"\n位置：{esc(inc['ns'] or '-')} · {esc(inc['kind'])} `{esc(inc['name'])}`"
        diag = self._diag_text(inc, plan) or ("\n诊断：有自动修复，先修了再看；修不好会再诊断" if done else "")
        did = ("\n已处理：\n" + "\n".join(self._action_text(d) for d in done)) if done else "\n已处理：没有自动处理"
        notes = _j(inc["notes"], [])
        nt = ("\n说明：" + "；".join(esc(n) for n in notes)) if notes else ""
        return head + where + diag + did + nt + self._steps_text(inc)

    # --- approvals -------------------------------------------------------------------------------------
    def decide(self, aid, verdict, operator, via="dashboard", hash_=None, now=None):
        """approve | reject one pending approval. -> (http code, body)."""
        now = now or time.time()
        with self.store.tx():
            self.expire(now)
            self.reconcile(now)
            a = self.store.one("SELECT * FROM doctor_approvals WHERE id=?", (aid,))
            if not a:
                return 404, {"ok": False, "error": "没有这个审批"}
            if via == "dashboard" and verdict == "approve" and not (isinstance(hash_, str) and hash_ == a["hash"]):
                return 409, {"ok": False, "error": "动作和审批不一致（hash 不符），刷新后再试"}
            if a["status"] != "pending":
                return 409, {"ok": False, "error": f"这个审批已经是 {a['status']}，不能再用"}
            inc = self.incident(a["incident_id"])
            if not inc or inc["status"] == "resolved":
                return 409, {"ok": False, "error": "这个问题已经恢复了"}
            act = pb.normalize(_j(a["action"], {}))
            why = self.host_refused(act) if act else None
            if verdict == "approve" and (act is None or why):
                return 409, {"ok": False, "error": f"这个动作不在允许的名单里：{why or '格式不对'}"}
            status = "approved" if verdict == "approve" else "rejected"
            self.store.x("UPDATE doctor_approvals SET status=?, decided_by=?, decided_ts=?, via=? WHERE id=? AND status='pending'",
                         (status, str(operator)[:64], now, via, aid))
            label = pb.label(_j(a["action"], {})) if pb.normalize(_j(a["action"], {})) else "?"
            if status == "approved":
                self.say(inc["id"], f"👍 {esc(operator)} 批准了 {a['seq']}. `{esc(label)}`，doctor 5 分钟内执行。")
            else:
                self.say(inc["id"], f"👎 {esc(operator)} 拒绝了 {a['seq']}. `{esc(label)}`。")
        return 200, {"ok": True, "status": status}

    def approval_done(self, aid, body, now=None):
        now = now or time.time()
        with self.store.tx():
            a = self.store.one("SELECT * FROM doctor_approvals WHERE id=?", (aid,))
            if not a:
                return 409, {"ok": False, "error": "not dispatched"}
            # unknown: the result came after the 10 minutes; it is still the real one, but only when the hub's
            # own reconcile set `unknown` (ok IS NULL). A /done repeated after its result was recorded (the doctor
            # retries one it did not see answered) is acknowledged and ignored.
            if a["status"] in ("done", "failed", "skipped") or (a["status"] == "unknown" and a["ok"] is not None):
                return 200, {"ok": True, "ignored": "already recorded"}
            if a["status"] not in ("dispatched", "unknown"):
                return 409, {"ok": False, "error": "not dispatched"}
            ok = body.get("ok") is True
            unknown = not ok and body.get("unknown") is True  # a host action that timed out: it may have run
            skipped = not ok and not unknown and body.get("skipped") is True  # e.g. the node was Ready again
            result = str(body.get("result") or "")[:300]
            self.store.x("UPDATE doctor_approvals SET status=?, done_ts=?, ok=?, result=? WHERE id=?",
                         ("done" if ok else "unknown" if unknown else "skipped" if skipped else "failed", now, int(ok), result, aid))
            act = _j(a["action"], {})
            if (ok or unknown) and pb.normalize(act):  # the hourly run must not act on the same target (or its owner) within 6 h
                extra = body.get("keys") if isinstance(body.get("keys"), list) else []
                self._acted(self._keys(a, extra[:4]), now)
            d = {"action": act, "ok": ok, "result": result, "forbidden": body.get("forbidden") is True and not skipped,
                 "ts": now, "approval_id": aid}
            if unknown:
                d["unknown"] = True
            if skipped:
                d["skipped"] = True
            self._push(a["incident_id"], "actions", [self._action_entry(d, now)])
            if body.get("log") and pb.normalize(act):  # host output (scrubbed by the doctor): the incident log, never Slack
                self._push(a["incident_id"], "logs", [{"ts": now, "action": pb.label(pb.normalize(act)), "log": str(body["log"])[-20000:]}])
            if d["forbidden"]:
                self.store.x("UPDATE doctor_incidents SET status='needs_human' WHERE id=? AND status!='resolved'", (a["incident_id"],))
            elif ok:
                self.store.x("UPDATE doctor_incidents SET status='fixing' WHERE id=? AND status!='resolved'", (a["incident_id"],))
            self.say(a["incident_id"], "（已批准）" + self._action_text(d))
        return 200, {"ok": True}

    def is_reply(self, meta, text):
        """Read only: an exact doctor reply inside an incident's thread."""
        channel, ts, root = meta.get("channel"), meta.get("ts"), meta.get("thread_ts")
        return bool(channel and root and ts and root != ts and parse_reply(text) and self.store.one(
            "SELECT id FROM doctor_incidents WHERE channel=? AND thread_ts=?", (channel, root)))

    def slack_command(self, meta, text, now=None):
        """A Slack message. True when it was a doctor reply in an incident's thread (consumed), else False."""
        now = now or time.time()
        channel, ts, root = meta.get("channel"), meta.get("ts"), meta.get("thread_ts")
        if not (channel and root and ts and root != ts):
            return False  # not a reply inside a thread
        inc = self.store.one("SELECT * FROM doctor_incidents WHERE channel=? AND thread_ts=? ORDER BY id DESC LIMIT 1", (channel, root))
        cmd = parse_reply(text)
        if not inc or not cmd:
            return False
        user = meta.get("user")
        if self.allowed is None or user not in self.allowed:
            self.log(f"doctor: reply {text!r} by {user} ignored (not in SLACK_ALLOWED_USERS)")
            return True
        verb, n = cmd
        if verb == "mute":
            with self.store.tx():
                self.store.x("UPDATE doctor_approvals SET status='rejected', decided_by=?, decided_ts=?, via='slack' "
                             "WHERE incident_id=? AND status='pending'", (user, now, inc["id"]))
                self.store.x("INSERT INTO doctor_msgs(incident_id,ts,text) VALUES(?,?,?)",
                             (inc["id"], now, "🔕 已忽略：24 小时内不再提醒这个问题（不自动处理，也不请求批准）。"))
                self.store.x("UPDATE doctor_incidents SET muted_until=? WHERE id=?", (now + MUTE, inc["id"]))
            return True
        q = "SELECT id, seq FROM doctor_approvals WHERE incident_id=? AND status='pending' AND expires>?"
        rows = self.store.rows(q + (" AND seq=?" if n else "") + " ORDER BY seq", (inc["id"], now, n) if n else (inc["id"], now))
        if not rows:
            self.say(inc["id"], "这个问题现在没有等待批准的动作" + (f"（没有第 {n} 个，或者已经用过/过期了）" if n else "") + "。")
            return True
        who = f"<@{user}>"
        for r in rows:
            self.decide(r["id"], verb, who, via="slack", now=now)
        return True

    # --- loop ------------------------------------------------------------------------------------------
    def tick(self, now=None):
        now = now or time.time()
        with self.store.tx():
            self.reconcile(now)
        if self.slack and self.channel:
            self.post(now)

    def post(self, now):
        stuck = set()
        for m in self.store.rows("SELECT * FROM doctor_msgs WHERE posted IS NULL ORDER BY id LIMIT 20"):
            if m["incident_id"] in stuck:
                continue
            if (m["next_try"] or 0) > now:
                stuck.add(m["incident_id"])  # keep the thread's order
                continue
            inc = self.incident(m["incident_id"])
            try:
                ts = self.slack.post(inc["channel"] or self.channel, m["text"], inc["thread_ts"])
                if not inc["thread_ts"]:
                    self.store.x("UPDATE doctor_incidents SET channel=?, thread_ts=? WHERE id=?", (self.channel, ts, inc["id"]))
                self.store.x("UPDATE doctor_msgs SET posted=?, error=NULL WHERE id=?", (ts or "?", m["id"]))
            except Exception as err:  # noqa: BLE001
                n = (m["attempts"] or 0) + 1
                msg = f"{type(err).__name__}: {str(err)[:200]}"
                stuck.add(m["incident_id"])
                if n >= MAX_ATTEMPTS:
                    self.store.x("UPDATE doctor_msgs SET attempts=?, error=?, posted='failed' WHERE id=?", (n, msg, m["id"]))
                    self.log(f"doctor: slack message {m['id']} failed for good:", msg[:120])
                else:
                    self.store.x("UPDATE doctor_msgs SET attempts=?, error=?, next_try=? WHERE id=?",
                                 (n, msg, now + min(1800, 5 * 2 ** (n - 1)), m["id"]))

    # --- dashboard -------------------------------------------------------------------------------------
    def _public(self, inc, with_evidence=False):
        out = {"id": inc["id"], "fp": inc["fp"], "check": inc["check_name"], "severity": inc["severity"],
               "target": {"ns": inc["ns"], "kind": inc["kind"], "name": inc["name"]}, "summary": inc["summary"],
               "status": inc["status"], "opened": inc["opened"], "updated": inc["updated"], "resolved": inc["resolved"],
               "reopened": inc["reopened"], "muted_until": inc["muted_until"] or None,
               "diagnosis": {"text": inc["diagnosis"], "confidence": inc["confidence"]} if inc["diagnosis"] else None,
               "diagnosis_error": inc["diagnosis_error"], "manual_steps": _j(inc["manual_steps"], []),
               "notes": _j(inc["notes"], []), "actions": _j(inc["actions"], []),
               "slack": {"channel": inc["channel"], "thread_ts": inc["thread_ts"]} if inc["thread_ts"] else None}
        return out

    def view(self, now=None):
        now = now or time.time()
        with self.store.tx():
            self.expire(now)
            self.reconcile(now)
        open_ = [self._public(i) for i in self.store.rows(
            "SELECT * FROM doctor_incidents WHERE status!='resolved' ORDER BY CASE severity WHEN 'critical' THEN 0 ELSE 1 END, opened DESC")]
        recent = [self._public(i) for i in self.store.rows(
            "SELECT * FROM doctor_incidents WHERE status='resolved' AND resolved>? ORDER BY resolved DESC LIMIT 50", (now - RECENT,))]
        approvals = []
        for a in self.store.rows("SELECT a.*, i.summary, i.severity, i.ns, i.kind, i.name FROM doctor_approvals a JOIN "
                                 "doctor_incidents i ON i.id=a.incident_id WHERE a.status='pending' ORDER BY a.id"):
            act = _j(a["action"], {})
            approvals.append({"id": a["id"], "incident_id": a["incident_id"], "seq": a["seq"], "action": act,
                              "label": pb.label(act) if pb.normalize(act) else "?", "hash": a["hash"], "created": a["created"],
                              "expires": a["expires"], "incident": {"summary": a["summary"], "severity": a["severity"],
                                                                     "target": {"ns": a["ns"], "kind": a["kind"], "name": a["name"]}}})
        return {"ok": True, "now": now, "last_run": self.store.cfg("doctor_last_run"), "open": open_,
                "recent": recent, "approvals": approvals}
