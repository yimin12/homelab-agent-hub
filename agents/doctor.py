"""Homelab doctor: two CronJobs (deploy/doctor.yaml) running this module.

DOCTOR_TASK=check, hourly: checks the whole homelab, fixes what is safe and reversible, asks about the rest.
  1. canary: a dry-run Job the admission policy must refuse; if it is not refused, no writes this run and a
     critical finding (the limits the doctor relies on are missing or broken)
  2. GET  hub /api/internal/doctor/state      the doctor state blob, the open incidents (and a lease)
  3. run every check (agents/doctor_checks.py)
  4. per finding: tier-1 action if the playbook allows it (DOCTOR_MODE=fix), otherwise a proposal for approval;
     Claude diagnoses incidents that are new without a tier-1 fix, or still open after their fix
  5. POST hub /api/internal/doctor/report     run summary, findings with their plan, actions, new state

DOCTOR_TASK=approvals, every 5 minutes: the canary, then GET .../state?task=approvals, re-check and run each
approved action, POST .../approvals/<id>/done. No checks, no model.

The hub is the only writer of SQLite and the only one that talks to Slack. DOCTOR_MODE=report never writes
to the cluster. Code/config changes, Terraform, Vault unseal, host reboots, secret rotation and deleting data
are never done here: they are manual steps for a person."""
import json
import os
import sys
import time
import urllib.error
import urllib.request

from . import doctor_checks as checks
from . import doctor_diag as diag
from . import doctor_playbook as pb
from .kube import Client, KubeError
from .llm import FatalLLMError, call

HUB = os.environ.get("HUB_URL", "http://hub.agents.svc:8080")
TOKEN = os.environ.get("DOCTOR_TOKEN", "")
DIAG_BUDGET = 540  # seconds of a run that may go to Claude (the Job's deadline is 900)


class HubError(RuntimeError):
    pass


def hub_call(method, path, body=None):
    req = urllib.request.Request(HUB + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"X-Doctor-Token": TOKEN, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        e.close()
        raise HubError(f"hub {method} {path}: HTTP {e.code}") from None


SEV = {"critical": 0, "warning": 1}


CANARY_MARK = "ValidatingAdmissionPolicy 'agents-doctor-"
CANARY_NS = "agents"


def own_image(kube):
    """The image of this pod (the canary needs some image; it is never run)."""
    pod, ns = os.environ.get("POD_NAME"), os.environ.get("POD_NAMESPACE", CANARY_NS)
    if pod:
        try:
            return ((kube.get(f"/api/v1/namespaces/{ns}/pods/{pod}").get("spec") or {}).get("containers") or [{}])[0].get("image")
        except Exception:  # noqa: BLE001 - fall back below
            pass
    return os.environ.get("DOCTOR_IMAGE", "git.dev.example.com/yimin12/homelab-agents:main")


def canary(kube, image=None):
    """None when the admission policy is in place (it refuses a Job no allowlisted CronJob owns), else why not.
    A server-side dry run: nothing is created whatever the answer."""
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "doctor-canary", "namespace": CANARY_NS},
           "spec": {"suspend": True, "backoffLimit": 0, "template": {"spec": {
               "restartPolicy": "Never", "containers": [{"name": "canary", "image": image or own_image(kube), "command": ["true"]}]}}}}
    try:
        kube.dry_run("POST", f"/apis/batch/v1/namespaces/{CANARY_NS}/jobs", job)
    except KubeError as e:
        if e.code in (403, 422) and CANARY_MARK in e.message:
            return None
        return f"canary 得到 HTTP {e.code}：{e.message[:160]}"
    return "canary 被集群接受了（dry run 成功）：准入策略不在"


def canary_finding(why):
    return checks.finding("doctor_canary", "critical", CANARY_NS, "Check", "doctor-admission",
                          "doctor admission limits missing or broken：本轮不做任何写操作", {"canary": why},
                          manual=["检查 ValidatingAdmissionPolicy agents-doctor-* 和它们的 binding 是否还在、是否生效",
                                  "修好之前 doctor 只报告，不会自动处理任何问题"])


def run_approvals(kube, hub=hub_call, mode="report", cfg=None, now=None, image=None):
    """DOCTOR_TASK=approvals: execute approved actions (re-checking each target first), report each result."""
    now = now if now is not None else time.time()
    cfg = cfg or checks.load_config()
    mode = mode if mode in ("report", "fix") else "report"
    off = canary(kube, image)
    got = hub("GET", "/api/internal/doctor/state?task=approvals")
    play = pb.Playbook(kube, cfg, {}, mode, now)
    play.writes_off = off
    out = []
    for ap in got.get("approved") or []:
        a = pb.normalize(ap.get("action"))
        res = play.run(a, approved=True) if a else {"action": ap.get("action"), "ok": False, "result": "动作格式不对，没有执行"}
        res.update(fp=ap.get("fp"), approval_id=ap.get("id"))
        out.append(res)
        hub("POST", f"/api/internal/doctor/approvals/{int(ap['id'])}/done",
            {"ok": res["ok"], "result": res.get("result", ""), "forbidden": bool(res.get("forbidden"))})
    return {"mode": mode, "canary": off or "ok", "actions": len(out), "writes": len(kube.writes)}, out


def run(kube, hub=hub_call, mode="report", cfg=None, now=None, llm=call, checks_list=None, clock=time.time, image=None):
    now = now if now is not None else clock()
    cfg = cfg or checks.load_config()
    mode = mode if mode in ("report", "fix") else "report"
    off = canary(kube, image)  # before any write
    got = hub("GET", "/api/internal/doctor/state")
    if got.get("busy"):  # another check run still holds the hub's lease
        return {"busy": True}, [], []
    state = got.get("state") if isinstance(got.get("state"), dict) else {}
    incidents = got.get("incidents") or {}  # fp -> {id, status, muted_until}
    play = pb.Playbook(kube, cfg, state, mode, now)
    play.writes_off = off
    play.prune()
    actions = []

    ctx = checks.Ctx(kube, now, state, cfg)
    findings, check_status = checks.run_all(ctx, checks_list)
    if off:
        findings.append(canary_finding(off))
    # pods before workloads: the most specific finding acts first; the others see the target already handled
    order = {name: i for i, (name, _) in enumerate(checks.CHECKS)}
    findings.sort(key=lambda f: (order.get(f["check"], 99), SEV.get(f["severity"], 2), f["fp"]))
    known = state.setdefault("known", {})
    llm_dead, t0 = None, clock()

    for f in findings:
        k = known.setdefault(f["fp"], {"first": int(now)})
        inc = incidents.get(f["fp"]) or {}
        plan = {"status": "open", "done": [], "proposals": [], "notes": [], "manual_steps": list(f.pop("manual", []) or []),
                "diagnosis": None, "diagnosis_error": None, "new": not inc or inc.get("status") == "resolved"}
        f["plan"] = plan
        if inc.get("muted_until") and inc["muted_until"] > now:
            plan["status"] = "muted"
            continue
        fix_failed = bool(k.get("fixed_at")) and now - k["fixed_at"] > 300
        if fix_failed and not k.get("escalated"):
            plan["notes"].append(f"上一轮的修复（{k.get('fix', '')}）之后问题还在")
            plan["fix_failed"] = True
        tier1_planned = False
        for raw in f.get("fix") or []:
            a = pb.normalize(raw)
            if a is None:
                continue
            if (state.get("acted") or {}).get(pb.target_key(a)) == int(now) and mode == "fix":
                plan["notes"].append(f"{pb.label(a)}：本轮已经由另一个发现执行过")
                plan["covered"] = tier1_planned = True
                continue
            tier, why = play.classify(a)
            if tier == "never":
                plan["notes"].append(why)
            elif tier == "no_permission":
                plan["notes"].append(f"{pb.label(a)}：{why}，需要人来处理")
                plan["no_permission"] = True
            elif tier == "tier2":
                plan["notes"].append(f"{pb.label(a)} 需要批准：{why}")
                if a not in plan["proposals"]:
                    plan["proposals"].append(a)
            elif fix_failed:
                plan["notes"].append(f"{pb.label(a)} 已经试过，不再自动重复")
            elif mode != "fix":
                plan["notes"].append(f"fix 模式下会自动执行 {pb.label(a)}")
                tier1_planned = True
            elif off:
                plan["notes"].append(f"{pb.label(a)}：本轮禁止写入（准入 canary 没通过），需要人来处理")
                plan["no_permission"] = True
            elif not play.rate_ok(a):
                plan["notes"].append(f"{pb.label(a)}：6 小时内已经处理过这个目标")
                tier1_planned = True  # its earlier fix is still being verified
            elif play.budget() <= 0:
                plan["notes"].append(f"{pb.label(a)}：本轮动作已满 {pb.PER_RUN} 个，下一轮再做")
                tier1_planned = True
            else:
                res = play.run(a, f.get("evidence"))
                res["fp"] = f["fp"]
                actions.append(res)
                plan["done"].append(res)
                if res["ok"]:
                    tier1_planned = True
                    k.update(fixed_at=int(now), fix=pb.label(a))
                elif res.get("forbidden"):
                    plan["no_permission"] = True
        # diagnosis: new without a tier-1 fix, or still open after its fix
        want = (plan["new"] and not tier1_planned) or plan.get("fix_failed")
        if want and f["check"] not in ("check_error", "doctor_canary"):
            if llm_dead:
                plan["diagnosis_error"] = llm_dead
            elif clock() - t0 > DIAG_BUDGET:
                plan["diagnosis_error"] = "本轮诊断时间用完了，下一轮再诊断"
            else:
                try:
                    out, err = diag.diagnose(kube, f, state, now, llm=llm)
                except FatalLLMError as e:
                    llm_dead = f"Claude 不可用（登录或额度问题）：{str(e)[:120]}"
                    out, err = None, llm_dead
                plan["diagnosis_error"] = err
                if out:
                    plan["diagnosis"] = {"text": out["diagnosis"], "confidence": out["confidence"]}
                    plan["manual_steps"] += [s for s in out["manual_steps"] if s not in plan["manual_steps"]]
                    for a in out["actions"]:
                        if play.classify(a)[0] in ("tier1", "tier2") and a not in plan["proposals"]:
                            plan["proposals"].append(a)  # the model's actions always need approval
                    if out["dropped"]:
                        plan["notes"].append(f"丢弃了 {len(out['dropped'])} 个不合规的建议动作")
            if plan.get("fix_failed"):
                k["escalated"] = True
        if any(d["ok"] for d in plan["done"]) or plan.get("covered"):
            plan["status"] = "fixing"
        elif plan["proposals"]:
            plan["status"] = "awaiting_approval"
        elif plan.get("no_permission") or plan.get("fix_failed") or plan["diagnosis"] or plan["manual_steps"] \
                or not tier1_planned or k.get("escalated"):
            plan["status"] = "needs_human"

    for f in findings:  # the hub stores evidence: never secrets
        f["evidence"] = json.loads(diag.scrub(json.dumps(f.get("evidence") or {}, ensure_ascii=False)))
    # forget incidents that are gone and closed
    present = {f["fp"] for f in findings}
    for fp in list(known):
        if fp not in present and (incidents.get(fp) or {}).get("status") in (None, "resolved"):
            known.pop(fp)
    summary = {"started": int(now), "finished": int(clock()), "mode": mode, "checks": check_status, "canary": off or "ok",
               "notes": ctx.notes[:20], "findings": len(findings), "actions": len(actions),
               "ok": not findings, "writes": len(kube.writes)}
    hub("POST", "/api/internal/doctor/report", {"run": summary, "findings": findings, "actions": actions, "state": state})
    return summary, findings, actions


def main():
    mode = os.environ.get("DOCTOR_MODE", "report")
    kube = Client()
    if os.environ.get("DOCTOR_TASK", "check") == "approvals":
        try:
            s, out = run_approvals(kube, mode=mode)
        except HubError as e:
            print("doctor:", e, file=sys.stderr)
            return 1
        print(f"doctor approvals ({mode}, canary {s['canary']}): {s['actions']} action(s)")
        for r in out:
            print(f"  #{r.get('approval_id')} {r.get('ok')}: {r.get('result', '')}")
        return 0
    try:
        s, findings, actions = run(kube, mode=mode)
    except HubError as e:
        print("doctor:", e, file=sys.stderr)
        return 1
    if s.get("busy"):
        print("doctor: another run is in progress, nothing to do")
        return 0
    if mode != "fix" and kube.writes:  # never: report mode has no write path
        print("doctor: BUG: writes in report mode:", kube.writes, file=sys.stderr)
        return 2
    print(f"doctor ({mode}): {len(findings)} finding(s), {len(actions)} action(s), checks "
          f"{sum(1 for v in s['checks'].values() if v == 'ok')}/{len(s['checks'])} ok, canary {s['canary']}, writes {s['writes']}")
    for f in findings:
        print(f"  [{f['severity']}] {f['check']} {f['target']['ns']}/{f['target']['name']}: {f['plan']['status']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
