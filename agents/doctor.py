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
approved action, POST .../approvals/<id>/done. No checks, no model. Host actions (agents/doctor_hosts.py: ssh to a
forced command on the host) run only here, and once an hour (when the hub says so) the SSH access probe runs:
POST .../host-access.

The hub is the only writer of SQLite and the only one that talks to Slack. DOCTOR_MODE=report never writes
to the cluster. Code/config changes, Terraform, Vault unseal, host reboots, secret rotation and deleting data
are never done here: they are manual steps for a person."""
import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.request

from . import doctor_checks as checks
from . import doctor_diag as diag
from . import doctor_hosts as hosts
from . import doctor_playbook as pb
from .kube import Client, KubeError
from .llm import FatalLLMError, call

HUB = os.environ.get("HUB_URL", "http://hub.agents.svc:8080")
# The check task's key is DOCTOR_TOKEN; the approvals task has its own, DOCTOR_APPROVALS_TOKEN (review 2026-12-12):
# each opens only its own hub routes (agents/hub.py), and each CronJob mounts only its own.
TOKEN = (os.environ.get("DOCTOR_APPROVALS_TOKEN", "") if os.environ.get("DOCTOR_TASK") == "approvals"
         else os.environ.get("DOCTOR_TOKEN", ""))
# Time budget of a check run, in seconds from its start, against the Job's activeDeadlineSeconds (900):
DEADLINE = 900
LLM_CUTOFF = DEADLINE - 360  # no new Claude call after this (a call may take 240 s)
STOP_WORK = DEADLINE - 120   # findings not handled by now are reported unhandled
REPORT_BY = DEADLINE - 60    # the report is sent (retries included) by this time at the latest


_sleep = time.sleep  # tests replace it


class HubError(RuntimeError):
    pass


def hub_call(method, path, body=None, timeout=30):
    req = urllib.request.Request(HUB + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"X-Doctor-Token": TOKEN, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        e.close()
        raise HubError(f"hub {method} {path}: HTTP {e.code}") from None
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise HubError(f"hub {method} {path}: {type(e).__name__}: {getattr(e, 'reason', e)}"[:300]) from None


def _err(e):
    return f"{type(e).__name__}: {e}"[:300]


def send_report(hub, body, clock, start):
    """POST the run report, retrying until REPORT_BY. When the full report is refused, a short one (no
    findings, no check counted ok, so no incident changes) still carries the state and the error.
    Raises HubError when neither got through."""
    last, tries = None, 0
    while True:
        left = REPORT_BY - (clock() - start)
        if tries and left < 5:
            break
        tries += 1
        try:
            return hub("POST", "/api/internal/doctor/report", body)
        except Exception as e:  # noqa: BLE001 - the hub, the network, or a body it refuses
            last = _err(e)
            print(f"doctor: report attempt {tries} failed: {last}", file=sys.stderr)
        if tries == 2 and body.get("findings"):  # the body itself may be the problem: send the short one
            run = {**body["run"], "checks": {}, "error": "; ".join(x for x in (body["run"].get("error"), f"完整报告发送失败：{last}") if x)}
            body = {"run": run, "findings": [], "actions": body.get("actions") or [], "state": body.get("state")}
        if tries >= 5:
            break
        _sleep(min(5, max(0, REPORT_BY - (clock() - start) - 5)))
    raise HubError(f"report not sent: {last}")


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


def run_approvals(kube, hub=hub_call, mode="report", cfg=None, now=None, image=None, ssh=None):
    """DOCTOR_TASK=approvals: execute approved actions (re-checking each target first), report each result.
    A result the hub does not take is retried once; the others are still reported, and the summary carries
    the error (an approval left without /done becomes `unknown` on the hub after 10 minutes)."""
    now = now if now is not None else time.time()
    cfg = cfg or checks.load_config()
    mode = mode if mode in ("report", "fix") else "report"
    off = canary(kube, image)
    got = hub("GET", "/api/internal/doctor/state?task=approvals")
    play = pb.Playbook(kube, cfg, {}, mode, now)
    play.writes_off = off
    play.task, play.ssh = "approvals", ssh
    out, errors = [], []
    for ap in got.get("approved") or []:
        a = pb.normalize(ap.get("action"))
        try:
            res = play.run(a, approved=True) if a else {"action": ap.get("action"), "ok": False, "result": "动作格式不对，没有执行"}
        except Exception as e:  # noqa: BLE001 - reported as a failed action, the others still run
            res = {"action": a, "ok": False, "result": f"出错：{_err(e)}"}
        res.update(fp=ap.get("fp"), approval_id=ap.get("id"))
        out.append(res)
        body = {"ok": res["ok"], "result": res.get("result", ""), "forbidden": bool(res.get("forbidden")), "keys": res.get("keys") or []}
        if res.get("skipped") and not res["ok"]:  # not run at all (e.g. "节点已恢复，未执行"): the hub records it as skipped
            body["skipped"] = True
        if res.get("unknown"):
            body["unknown"] = True
        if res.get("log"):
            body["log"] = diag.scrub(str(res["log"]))[-10000:]
        for attempt in (1, 2):
            try:
                hub("POST", f"/api/internal/doctor/approvals/{int(ap['id'])}/done", body)
                break
            except Exception as e:  # noqa: BLE001
                if attempt == 2:
                    errors.append(f"#{ap.get('id')}: {_err(e)}")
    s = {"mode": mode, "canary": off or "ok", "actions": len(out), "writes": len(kube.writes)}
    if got.get("probe_hosts"):  # hourly (the hub keeps the time): read-only `ping` on every host
        try:
            res = hosts.probe(cfg, **({"runner": ssh} if ssh else {}))
            hub("POST", "/api/internal/doctor/host-access", {"results": res})
            s["probe"] = {h: r["ok"] for h, r in res.items()}
        except Exception as e:  # noqa: BLE001 - the actions above are reported already
            errors.append(f"host probe: {_err(e)}")
    if errors:
        s["error"] = "结果没有交给 hub：" + "; ".join(errors)
    return s, out


def run(kube, hub=hub_call, mode="report", cfg=None, now=None, llm=call, checks_list=None, clock=time.time, image=None):
    """One check run. Once the hub's state is in hand, a report is always sent: whatever fails later (a
    check-independent exception, an action, the model, scrubbing) ends the loop early, and the report still
    carries the state (acted targets, fix times, model call counts) and the error, so nothing the run did is
    forgotten; the summary then has `error` and main() exits non-zero."""
    start = clock()
    now = now if now is not None else start
    cfg = cfg or checks.load_config()
    mode = mode if mode in ("report", "fix") else "report"
    off = canary(kube, image)  # before any write
    got = hub("GET", "/api/internal/doctor/state")
    if got.get("busy"):  # another check run still holds the hub's lease
        return {"busy": True}, [], []
    state = got.get("state") if isinstance(got.get("state"), dict) else {}
    incidents = got.get("incidents") or {}  # fp -> {id, status, muted_until}
    actions, findings, check_status, error = [], [], {}, None
    ctx = checks.Ctx(kube, now, state, cfg)
    ctx.host_access = got.get("host_access") if isinstance(got.get("host_access"), dict) else {}
    ctx.host_probe_first = got.get("host_probe_first") if isinstance(got.get("host_probe_first"), (int, float)) else None
    try:
        play = pb.Playbook(kube, cfg, state, mode, now)
        play.writes_off = off
        play.prune()
        findings, check_status = checks.run_all(ctx, checks_list)
        if off:
            findings.append(canary_finding(off))
        # pods before workloads: the most specific finding acts first; the others see the target already handled
        order = {name: i for i, (name, _) in enumerate(checks.CHECKS)}
        findings.sort(key=lambda f: (order.get(f["check"], 99), SEV.get(f["severity"], 2), f["fp"]))
        _handle(findings, state, incidents, play, kube, mode, off, now, llm, clock, start, actions)
    except Exception as e:  # noqa: BLE001 - reported below, with what was done until here
        error = f"本轮出错，提前结束：{_err(e)}"
        traceback.print_exc()
    for f in findings:
        if not isinstance(f.get("plan"), dict):  # not reached: reported as it is, without acting on it
            f.pop("manual", None)
            f["plan"] = {"status": "open", "done": [], "proposals": [], "notes": [error or "本轮时间用完了，没有处理"],
                         "manual_steps": [], "diagnosis": None, "diagnosis_error": None, "new": False}
        try:  # the hub stores evidence: never secrets. Scrub the strings, never a JSON dump.
            f["evidence"] = diag.scrub_obj(f.get("evidence") or {})
        except Exception as e:  # noqa: BLE001
            f["evidence"] = {"error": f"evidence dropped: {type(e).__name__}"}
    # forget incidents that are gone and closed
    known = state.setdefault("known", {})
    present = {f["fp"] for f in findings}
    for fp in list(known):
        if fp not in present and (incidents.get(fp) or {}).get("status") in (None, "resolved"):
            known.pop(fp)
    summary = {"started": int(now), "finished": int(clock()), "mode": mode, "checks": check_status, "canary": off or "ok",
               "notes": ctx.notes[:20], "findings": len(findings), "actions": len(actions),
               "ok": not findings and not error, "writes": len(kube.writes)}
    if error:
        summary["error"] = error
    send_report(hub, {"run": summary, "findings": findings, "actions": actions, "state": state}, clock, start)
    return summary, findings, actions


def _handle(findings, state, incidents, play, kube, mode, off, now, llm, clock, start, actions):
    """Plan, act and diagnose per finding (mutates findings, state and actions in place)."""
    known = state.setdefault("known", {})
    llm_dead = None
    for f in findings:
        if clock() - start > STOP_WORK:
            break  # the rest is reported unhandled (run())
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
            if mode == "fix" and any((state.get("acted") or {}).get(key) == int(now) for key in play.keys(a)):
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
            elif clock() - start > LLM_CUTOFF:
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
        if plan["proposals"]:  # the 6-hour keys of each proposal (a pod's controller owner), kept with its approval
            plan["keys"] = {pb.target_key(a): play.keys(a) for a in plan["proposals"]}
        if any(d["ok"] for d in plan["done"]) or plan.get("covered"):
            plan["status"] = "fixing"
        elif plan["proposals"]:
            plan["status"] = "awaiting_approval"
        elif plan.get("no_permission") or plan.get("fix_failed") or plan["diagnosis"] or plan["manual_steps"] \
                or not tier1_planned or k.get("escalated"):
            plan["status"] = "needs_human"


def report_crash(hub, mode, err, now=None):
    """A run that failed before it could report (no state from the hub, or the report itself failed): a short
    report with the error and no check counted ok, so no incident changes and the stored state is kept."""
    now = int(now if now is not None else time.time())
    run_ = {"started": now, "finished": int(time.time()), "mode": mode, "checks": {}, "canary": "unknown", "notes": [],
            "findings": 0, "actions": 0, "ok": False, "writes": 0, "error": err}
    try:
        hub("POST", "/api/internal/doctor/report", {"run": run_, "findings": [], "actions": []})
    except Exception as e:  # noqa: BLE001
        print("doctor: could not report the error either:", _err(e), file=sys.stderr)


def main(kube=None, hub=hub_call):
    """Exit code: 0 done, 1 the run failed (reported to the hub when it could be), 2 writes in report mode."""
    mode = os.environ.get("DOCTOR_MODE", "report")
    task = os.environ.get("DOCTOR_TASK", "check")
    try:
        kube = kube or Client()
        if task == "approvals":
            s, out = run_approvals(kube, hub=hub, mode=mode)
            print(f"doctor approvals ({mode}, canary {s['canary']}): {s['actions']} action(s)")
            for r in out:
                print(f"  #{r.get('approval_id')} {r.get('ok')}: {r.get('result', '')}")
            if s.get("error"):
                print("doctor:", s["error"], file=sys.stderr)
                return 1
            return 0
        s, findings, actions = run(kube, hub=hub, mode=mode)
    except Exception as e:  # noqa: BLE001 - every failure is reported and fails the Job
        traceback.print_exc()
        err = f"doctor 运行失败：{_err(e)}"
        print("doctor:", err, file=sys.stderr)
        if task != "approvals":
            report_crash(hub, mode, err)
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
    if s.get("error"):
        print("doctor:", s["error"], file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
