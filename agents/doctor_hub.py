"""The hub's side of the homelab doctor (agents/doctor.py): incidents, approvals, the doctor state, Slack.

Incident lifecycle: open -> fixing | awaiting_approval | needs_human -> resolved (its finding absent on 2
consecutive runs). An incident that comes back within 6 h of being resolved is re-opened (same Slack thread);
later it is a new incident.

Approvals are bound to (incident, action JSON hash), single use, and expire 24 h after they were asked for.
The dashboard approves by id + hash; in Slack the owner replies in the incident's thread with exactly
`批准`, `批准 2`, `拒绝` or `忽略` (mute the incident 24 h), and only users in SLACK_ALLOWED_USERS count.
Approved actions are picked up by the CronJob doctor-approvals (every 5 minutes, DOCTOR_TASK=approvals); the hub
itself starts nothing in the cluster and needs no Kubernetes permission for the doctor.

Slack (#agents): one thread per incident: when it opens (what, where, diagnosis or why none, what was done),
after each action, when approval is needed, when resolved. Never raw logs; healthy runs post nothing."""
import hashlib
import json
import os
import re
import time

from . import doctor_playbook as pb

NS = os.environ.get("AGENTS_NAMESPACE", "agents")
REOPEN_WITHIN = 6 * 3600
APPROVAL_TTL = 24 * 3600
MUTE = 24 * 3600
CLEAN_RUNS = 2
LEASE = 900  # a doctor check run holds the hub for at most its Job deadline
RECENT = 7 * 86400
MAX_ATTEMPTS = 48  # Slack retries, backoff capped at 30 min: about a day before a notice counts as failed
STATUSES = ("open", "fixing", "awaiting_approval", "needs_human", "resolved")

SCHEMA = """
CREATE TABLE IF NOT EXISTS doctor_incidents(id INTEGER PRIMARY KEY, fp TEXT, check_name TEXT, severity TEXT, ns TEXT,
    kind TEXT, name TEXT, summary TEXT, status TEXT, opened REAL, updated REAL, resolved REAL, last_seen REAL,
    clean_runs INT DEFAULT 0, reopened INT DEFAULT 0, channel TEXT, thread_ts TEXT, muted_until REAL DEFAULT 0,
    diagnosis TEXT, confidence REAL, diagnosis_error TEXT, manual_steps TEXT DEFAULT '[]', notes TEXT DEFAULT '[]',
    actions TEXT DEFAULT '[]', logs TEXT DEFAULT '[]', evidence TEXT DEFAULT '{}');
CREATE INDEX IF NOT EXISTS doctor_incidents_fp ON doctor_incidents(fp);
CREATE TABLE IF NOT EXISTS doctor_approvals(id INTEGER PRIMARY KEY, incident_id INT, seq INT, action TEXT, hash TEXT,
    status TEXT DEFAULT 'pending', created REAL, expires REAL, decided_by TEXT, decided_ts REAL, via TEXT,
    dispatched REAL, done_ts REAL, ok INT, result TEXT);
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


def esc(text):
    return str(text or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _j(s, default):
    try:
        v = json.loads(s) if s else default
    except ValueError:
        return default
    return v if isinstance(v, type(default)) else default


class Doctor:
    def __init__(self, store, slack=None, allowed=None, channel="", log=print):
        self.store, self.slack, self.allowed, self.channel, self.log = store, slack, allowed, channel, log
        store.c.executescript(SCHEMA)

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

    # --- doctor API ------------------------------------------------------------------------------------
    def state_for_doctor(self, now=None, task="check"):
        """check: the hourly run (holds a lease; gets the state and the open incidents). approvals: the
        5-minute run (no lease; gets up to PER_RUN approved actions, each handed out once)."""
        now = now or time.time()
        with self.store.tx():
            self.expire(now)
            if task == "approvals":
                approved = self.store.rows("SELECT a.id, a.action, i.fp FROM doctor_approvals a JOIN doctor_incidents i ON "
                                           "i.id=a.incident_id WHERE a.status='approved' ORDER BY a.decided_ts LIMIT ?", (pb.PER_RUN,))
                for a in approved:
                    self.store.x("UPDATE doctor_approvals SET status='dispatched', dispatched=? WHERE id=?", (now, a["id"]))
                    a["action"] = _j(a["action"], {})
                return {"approved": approved, "now": now}
            lease = self.store.cfg("doctor_lease", 0) or 0
            if lease > now:
                return {"busy": True}
            self.store.set_cfg("doctor_lease", now + LEASE)
            incs = {r["fp"]: {"id": r["id"], "status": r["status"], "muted_until": r["muted_until"] or 0}
                    for r in self.store.rows("SELECT id, fp, status, muted_until FROM doctor_incidents WHERE status!='resolved'")}
            return {"state": self.store.cfg("doctor_state", {}), "incidents": incs, "now": now}

    def expire(self, now):
        for a in self.store.rows("SELECT id, incident_id FROM doctor_approvals WHERE status='pending' AND expires<=?", (now,)):
            self.store.x("UPDATE doctor_approvals SET status='expired' WHERE id=?", (a["id"],))

    def report(self, body, now=None):
        now = now or time.time()
        findings = [f for f in body.get("findings") or [] if isinstance(f, dict) and isinstance(f.get("fp"), str)]
        seen = set()
        with self.store.tx():
            for f in findings:
                seen.add(self._finding(f, now))
            for inc in self.store.rows("SELECT * FROM doctor_incidents WHERE status!='resolved'"):
                if inc["id"] in seen:
                    continue
                n = (inc["clean_runs"] or 0) + 1
                if n >= CLEAN_RUNS:
                    self.store.x("UPDATE doctor_incidents SET status='resolved', resolved=?, updated=?, clean_runs=? WHERE id=?",
                                 (now, now, n, inc["id"]))
                    self.store.x("UPDATE doctor_approvals SET status='obsolete' WHERE incident_id=? AND status IN ('pending','approved')",
                                 (inc["id"],))
                    self.say(inc["id"], f"✅ 已恢复：连续 {n} 次巡检都正常。{esc(inc['summary'])}")
                else:
                    self.store.x("UPDATE doctor_incidents SET clean_runs=? WHERE id=?", (n, inc["id"]))
            run = body.get("run") if isinstance(body.get("run"), dict) else {}
            self.store.set_cfg("doctor_last_run", {**run, "received": now,
                                                   "open": self.store.one("SELECT COUNT(*) n FROM doctor_incidents WHERE status!='resolved'")["n"]})
            if isinstance(body.get("state"), dict):
                st = body["state"]
                # approved actions run in the other CronJob meanwhile: keep the newest per-target times of both
                acted = {**((self.store.cfg("doctor_state", {}) or {}).get("acted") or {})}
                for k, v in (st.get("acted") or {}).items():
                    acted[k] = max(v, acted.get(k, 0))
                self.store.set_cfg("doctor_state", {**st, "acted": acted})
            self.store.set_cfg("doctor_lease", 0)
        return {"ok": True, "incidents": len(seen)}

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
        if kind in ("open", "reopen"):
            self.say(iid, self._open_text(inc, plan, done, kind == "reopen"))
        else:
            for d in done:
                self.say(iid, self._action_text(d))
            if plan.get("fix_failed"):
                self.say(iid, "⚠️ 自动修复之后问题还在，交给人处理。" + self._diag_text(inc, plan) + self._steps_text(inc))
        self._ask(iid, plan.get("proposals") or [], now)
        return iid

    def _action_entry(self, d, now):
        a = pb.normalize(d.get("action"))
        return {"ts": int(d.get("ts") or now), "label": pb.label(a) if a else "?", "ok": bool(d.get("ok")),
                "skipped": bool(d.get("skipped")), "forbidden": bool(d.get("forbidden")), "result": str(d.get("result", ""))[:300],
                "approval_id": d.get("approval_id")}

    def _ask(self, iid, proposals, now):
        """New approvals for actions not asked about in the last 24 h; one Slack message listing them."""
        new = []
        for raw in proposals:
            a = pb.normalize(raw)
            if a is None:
                continue
            h = action_hash(a)
            if self.store.one("SELECT id FROM doctor_approvals WHERE incident_id=? AND hash=? AND created>?",
                              (iid, h, now - APPROVAL_TTL)):
                continue
            seq = (self.store.one("SELECT MAX(seq) m FROM doctor_approvals WHERE incident_id=?", (iid,))["m"] or 0) + 1
            self.store.x("INSERT INTO doctor_approvals(incident_id,seq,action,hash,created,expires) VALUES(?,?,?,?,?,?)",
                         (iid, seq, json.dumps(a, sort_keys=True), h, now, now + APPROVAL_TTL))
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
        mark = "✅" if d.get("ok") else ("⏭️" if d.get("skipped") else "⛔" if d.get("forbidden") else "❌")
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
            if not a or a["status"] != "dispatched":
                return 409, {"ok": False, "error": "not dispatched"}
            ok = body.get("ok") is True
            result = str(body.get("result") or "")[:300]
            self.store.x("UPDATE doctor_approvals SET status=?, done_ts=?, ok=?, result=? WHERE id=?",
                         ("done" if ok else "failed", now, int(ok), result, aid))
            act = _j(a["action"], {})
            if ok and pb.normalize(act):  # the hourly run must not act on the same target within 6 h
                st = self.store.cfg("doctor_state", {}) or {}
                st.setdefault("acted", {})[pb.target_key(pb.normalize(act))] = int(now)
                self.store.set_cfg("doctor_state", st)
            d = {"action": act, "ok": ok, "result": result, "forbidden": body.get("forbidden") is True, "ts": now, "approval_id": aid}
            self._push(a["incident_id"], "actions", [self._action_entry(d, now)])
            if body.get("forbidden") is True:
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
