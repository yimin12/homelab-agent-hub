"""The doctor's tier-1 playbook: three typed actions and nothing else.

  restart_pod(ns, pod)        delete a pod whose controller (ownerReference controller=true) is a ReplicaSet or
                              DaemonSet; StatefulSet pods: tier 2 (approval). Bare and Job pods: never. In a
                              protected namespace: never by the doctor (a person does it; admission denies it too).
  rerun_cronjob(ns, name)     a Job "<cronjob>-dr-<unix ts>" from the CronJob's jobTemplate, exactly: labels and
                              annotations of jobTemplate.metadata, spec = jobTemplate.spec unchanged, one owner
                              reference (the CronJob, controller). Only CronJobs listed in rerun_cronjobs.
  delete_failed_job(ns, job)  a failed Job of a CronJob that has succeeded since (it keeps KubeJobFailed
                              firing); its last 80 log lines go into the incident first.

Guards: StatefulSet pods are tier 2 (run() refuses them unless approved); restarts in protected namespaces are
left to a person; rerun_cronjob and delete_failed_job are fine in any namespace the RBAC lets the doctor write
Jobs in (job_namespaces), and a rerun only for the CronJobs in rerun_cronjobs; one action per target per 6 h,
where a pod's target is its controller owner (Deployment, DaemonSet, StatefulSet): pod A, then pod B of the
same Deployment is the same target; at most 3 actions per run;
every action re-reads its target right before acting and skips when it changed. A 403 or 422 is an expected
answer (RBAC or the admission policy said no): it is recorded and the incident goes to a person.

The cluster writes this code makes (match RBAC to these, nothing more):
  DELETE /api/v1/namespaces/<ns>/pods/<pod>                   (restart_pod)
  POST   /apis/batch/v1/namespaces/<ns>/jobs                  (rerun_cronjob)
  DELETE /apis/batch/v1/namespaces/<ns>/jobs/<job>            (delete_failed_job)
  POST   /apis/batch/v1/namespaces/agents/jobs?dryRun=All     (the admission canary, agents/doctor.py: never stored)

Host actions (agents/doctor_hosts.py: pve_guest_start, lima_restart, host_service_restart) are always tier 2,
only on doctor-config's allowlists, and run only by the approvals task (task "approvals"), at most one per
host per run; lima_restart re-reads its node first and does nothing when it is Ready again."""
import re
import time

from . import doctor_checks as checks
from . import doctor_hosts as hosts
from .kube import KubeError, name_of, ns_of

KUBE_TYPES = ("restart_pod", "rerun_cronjob", "delete_failed_job")
TYPES = KUBE_TYPES + hosts.TYPES
ARGS = {"restart_pod": ("ns", "pod"), "rerun_cronjob": ("ns", "name"), "delete_failed_job": ("ns", "job"), **hosts.ARGS}
KIND = {"restart_pod": "Pod", "rerun_cronjob": "CronJob", "delete_failed_job": "Job", **hosts.KIND}
TARGET_ARG = {"restart_pod": "pod", "rerun_cronjob": "name", "delete_failed_job": "job", **hosts.TARGET_ARG}
DNS = re.compile(r"^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$")
PER_TARGET = 6 * 3600
PER_RUN = 3
LOG_LINES = 80


class Limit(Exception):
    """The action is allowed in general but not for this target: a person has to do it."""


def controller(obj):
    """Kind of the ownerReference with controller=true, or None."""
    for o in (obj.get("metadata") or {}).get("ownerReferences") or []:
        if o.get("controller") is True:
            return o.get("kind")
    return None


def rerun_job(cj, now):
    """The Job a rerun creates, in exactly the shape the admission policy accepts."""
    import copy
    m, tmpl = cj.get("metadata") or {}, (cj.get("spec") or {}).get("jobTemplate") or {}
    tm = tmpl.get("metadata") or {}
    meta = {"name": f"{m.get('name')}-dr-{int(now)}", "namespace": m.get("namespace"),
            "ownerReferences": [{"apiVersion": "batch/v1", "kind": "CronJob", "name": m.get("name"), "uid": m.get("uid"),
                                 "controller": True, "blockOwnerDeletion": True}]}
    if tm.get("labels"):
        meta["labels"] = copy.deepcopy(tm["labels"])
    if tm.get("annotations"):
        meta["annotations"] = copy.deepcopy(tm["annotations"])
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": copy.deepcopy(tmpl.get("spec") or {})}


def normalize(a):
    """A typed action {type, args} with exactly the right string arguments, else None."""
    if not isinstance(a, dict) or a.get("type") not in TYPES or not isinstance(a.get("args"), dict):
        return None
    want = ARGS[a["type"]]
    args = a["args"]
    if set(args) != set(want):
        return None
    if a["type"] in hosts.TYPES:
        if not hosts.valid_args(a["type"], args):
            return None
    elif not all(isinstance(args[k], str) and DNS.match(args[k]) and len(args[k]) <= 253 for k in want):
        return None
    return {"type": a["type"], "args": {k: args[k] for k in want}}


def is_host(a):
    return isinstance(a, dict) and a.get("type") in hosts.TYPES


def target(a):
    """(ns, kind, name) the action acts on; for a host action ns is the host."""
    return a["args"]["host" if is_host(a) else "ns"], KIND[a["type"]], a["args"][TARGET_ARG[a["type"]]]


def target_key(a):
    return "/".join(target(a))


def owner_key(ns, kind, name):
    return f"{ns}/{kind}/{name}"


def label(a):
    return f"{a['type']}({', '.join(a['args'][k] for k in ARGS[a['type']])})"


class Playbook:
    """Decides the tier of an action and runs it. `mode` report never writes."""

    def __init__(self, kube, cfg, state, mode, now=None):
        self.kube, self.cfg, self.state, self.mode = kube, cfg, state, mode
        self.now = now if now is not None else time.time()
        self.done = 0  # actions run (or attempted) this run
        self.protected = set(cfg.get("protected_namespaces") or [])
        self.job_ns = set(cfg.get("job_namespaces") or [])
        self.rerun_ok = set(cfg.get("rerun_cronjobs") or [])
        self.writes_off = None  # reason, when the admission canary failed: no writes this run
        self.task = "check"  # agents/doctor.py sets "approvals" in the approvals task: only it runs host actions
        self.ssh = None  # tests: a fake subprocess.run for host actions
        self.hosts_done = set()  # hosts that had an action this run (at most one each)
        self._pods, self._owners = {}, {}

    def _pod(self, ns, name):
        """The pod, read once per run (KubeError when it cannot be read)."""
        if (ns, name) not in self._pods:
            self._pods[(ns, name)] = self.kube.get(f"/api/v1/namespaces/{ns}/pods/{name}")
        return self._pods[(ns, name)]

    def owner(self, ns, pod):
        """(kind, name) of the pod's controller owner: the Deployment of its ReplicaSet, its DaemonSet or
        StatefulSet; the ReplicaSet itself when it has no Deployment; None for other pods."""
        if (ns, pod) in self._owners:
            return self._owners[(ns, pod)]
        out = None
        try:
            p = self._pod(ns, pod)
        except KubeError:
            p = None
        for o in ((p or {}).get("metadata") or {}).get("ownerReferences") or []:
            if o.get("controller") is not True:
                continue
            if o.get("kind") in ("DaemonSet", "StatefulSet"):
                out = (o["kind"], o.get("name"))
            elif o.get("kind") == "ReplicaSet":
                out = ("ReplicaSet", o.get("name"))
                try:
                    rss = self.kube.items(f"/apis/apps/v1/namespaces/{ns}/replicasets")
                except KubeError:
                    rss = []
                for r in rss:
                    if name_of(r) == o.get("name"):
                        dep = [x for x in (r.get("metadata") or {}).get("ownerReferences") or [] if x.get("kind") == "Deployment"]
                        if dep:
                            out = ("Deployment", dep[0].get("name"))
        self._owners[(ns, pod)] = out
        return out

    def keys(self, a):
        """The 6-hour keys of an action: its target, and for a pod also its controller owner."""
        out = [target_key(a)]
        if a["type"] == "restart_pod":
            ns, _, name = target(a)
            o = self.owner(ns, name)
            if o and o[1]:
                out.append(owner_key(ns, *o))
        return out

    # --- tiers -----------------------------------------------------------------------------------------
    def classify(self, a):
        """-> ("tier1" | "tier2" | "never" | "no_permission", reason)."""
        if is_host(a):  # never tier 1
            why = hosts.allowed(a, self.cfg)
            return ("never", why) if why else ("tier2", "主机动作都要先批准")
        ns, kind, name = target(a)
        if a["type"] in ("rerun_cronjob", "delete_failed_job"):
            if ns not in self.job_ns:
                return "no_permission", f"doctor 没有在 {ns} 里写 Job 的权限"
            if a["type"] == "rerun_cronjob" and f"{ns}/{name}" not in self.rerun_ok:
                return "no_permission", f"CronJob {ns}/{name} 不在允许重跑的名单里"
            if a["type"] == "rerun_cronjob" and len(f"{name}-dr-{int(self.now)}") > 63:
                return "no_permission", "重跑的 Job 名字会超过 63 个字符"
            return "tier1", ""
        try:
            pod = self._pod(ns, name)
        except KubeError as e:
            return "never", f"读不到 pod（{e.code}）"
        ctl = controller(pod)
        if ctl not in ("ReplicaSet", "DaemonSet", "StatefulSet"):
            return "never", "只重启由 ReplicaSet / DaemonSet / StatefulSet 控制的 pod（裸 pod 和 Job 的 pod 不动）"
        if ns in self.protected:
            return "no_permission", f"{ns} 是受保护的命名空间，doctor 不在这里重启 pod"
        if ctl == "StatefulSet":
            return "tier2", "StatefulSet 的 pod 要先批准"
        return "tier1", ""

    def rate_ok(self, a):
        acted = self.state.get("acted") or {}
        return all(acted.get(k) is None or self.now - acted[k] >= PER_TARGET for k in self.keys(a))

    def budget(self):
        return PER_RUN - self.done

    # --- running ---------------------------------------------------------------------------------------
    def run(self, a, evidence=None, approved=False):
        """Re-check, then act. -> {action, ok, result, skipped?, forbidden?, log?}. In report mode nothing is
        written and the answer says so."""
        out = {"action": a, "ok": False, "ts": int(self.now)}
        if self.mode != "fix":
            return {**out, "skipped": True, "result": "报告模式（DOCTOR_MODE=report），没有执行"}
        if self.writes_off:
            return {**out, "skipped": True, "result": f"本轮禁止写入：{self.writes_off}"}
        tier, why = self.classify(a)
        if tier in ("never", "no_permission"):
            return {**out, "forbidden": tier == "no_permission", "skipped": tier == "never", "result": why}
        if tier == "tier2" and not approved:
            return {**out, "skipped": True, "result": f"需要先批准，没有执行：{why}"}
        if is_host(a):
            return self._run_host(a, out)
        if self.budget() <= 0:
            return {**out, "skipped": True, "result": f"本轮已经执行了 {PER_RUN} 个动作，留到下一轮"}
        if not approved and not self.rate_ok(a):
            return {**out, "skipped": True, "result": "这个目标 6 小时内已经处理过"}
        try:
            changed = getattr(self, "_check_" + a["type"])(a, evidence or {})
            if changed:
                return {**out, "skipped": True, "result": f"目标变了，没有执行：{changed}"}
            self.done += 1
            keys = self.keys(a)
            for k in keys:
                self.state.setdefault("acted", {})[k] = int(self.now)
            res = getattr(self, "_do_" + a["type"])(a)
            return {**out, "ok": True, "keys": keys, **res}
        except Limit as e:
            return {**out, "forbidden": True, "result": str(e)}
        except KubeError as e:
            if e.code in (403, 422):  # RBAC or the admission policy: a limit, not a crash
                return {**out, "forbidden": True, "result": f"集群拒绝了（{e.code}）：{str(e)[:200]}"}
            if e.code == 404:
                return {**out, "skipped": True, "result": "目标已经不在了"}
            return {**out, "result": f"失败：{str(e)[:200]}"}

    def _run_host(self, a, out):
        """An approved host action, in the approvals task only (allowlist checked by classify())."""
        host = a["args"]["host"]
        if self.task != "approvals":
            return {**out, "skipped": True, "result": "主机动作只由 doctor-approvals 执行，巡检任务不执行"}
        if not hosts.installed():
            return {**out, "result": hosts.NOT_INSTALLED}
        if host in self.hosts_done:
            return {**out, "skipped": True, "result": f"本轮 {host} 已经执行过一个主机动作，下一轮再做"}
        if self.budget() <= 0:
            return {**out, "skipped": True, "result": f"本轮已经执行了 {PER_RUN} 个动作，留到下一轮"}
        if a["type"] == "lima_restart":  # the re-check: a node that is Ready again needs nothing
            node = hosts.lima_node(self.cfg, host, a["args"]["instance"])
            try:
                n = self.kube.get(f"/api/v1/nodes/{node}")
            except KubeError as e:
                return {**out, "result": f"读不到节点 {node}（{e.code}），没有执行"}
            if (checks.cond(n, "Ready") or {}).get("status") == "True":
                return {**out, "skipped": True, "result": "节点已恢复，未执行"}
        self.hosts_done.add(host)
        self.done += 1
        keys = self.keys(a)
        for k in keys:
            self.state.setdefault("acted", {})[k] = int(self.now)
        res = hosts.execute(a, self.cfg, **({"runner": self.ssh} if self.ssh else {}))
        return {**out, **res, "keys": keys}

    def prune(self):
        self.state["acted"] = {k: v for k, v in (self.state.get("acted") or {}).items() if self.now - v < PER_TARGET}

    # restart_pod
    def _check_restart_pod(self, a, ev):
        ns, _, name = target(a)
        pod = self.kube.get(f"/api/v1/namespaces/{ns}/pods/{name}")  # fresh: the re-check
        uid = (pod.get("metadata") or {}).get("uid")
        if ev.get("uid") and uid != ev["uid"]:
            return "pod 已经换了一个（uid 不同）"
        if controller(pod) not in ("ReplicaSet", "DaemonSet", "StatefulSet"):
            return "pod 没有 ReplicaSet / DaemonSet / StatefulSet 控制器"
        if not checks.pod_problem(pod, self.now) and not ev.get("restarts_now"):
            return "pod 现在已经正常"
        self._uid = uid
        return None

    def _do_restart_pod(self, a):
        ns, _, name = target(a)
        self.kube.write("DELETE", f"/api/v1/namespaces/{ns}/pods/{name}",
                        {"kind": "DeleteOptions", "apiVersion": "v1", "preconditions": {"uid": self._uid}})
        return {"result": f"已删除 pod {ns}/{name}，控制器会重建"}

    # rerun_cronjob
    def _cronjob_jobs(self, ns, cj):
        jobs = [j for j in self.kube.items(f"/apis/batch/v1/namespaces/{ns}/jobs") if checks.cronjob_of(j) == cj]
        return sorted(jobs, key=checks.job_time)

    def _check_rerun_cronjob(self, a, ev):
        ns, _, name = target(a)
        self._cj = self.kube.get(f"/apis/batch/v1/namespaces/{ns}/cronjobs/{name}")
        jobs = self._cronjob_jobs(ns, name)
        if any(not checks.job_failed(j) and not checks.job_succeeded(j) for j in jobs):
            return "这个 CronJob 现在有 Job 在跑"
        if not jobs or not checks.job_failed(jobs[-1]):
            return "最近一次 Job 已经不是失败状态"
        if ev.get("job_uid") and (jobs[-1].get("metadata") or {}).get("uid") != ev["job_uid"]:
            return "最近一次 Job 换了"
        spec = ((self._cj.get("spec") or {}).get("jobTemplate") or {}).get("spec") or {}
        if int(spec.get("parallelism") or 1) > 1 or int(spec.get("completions") or 1) > 1:
            raise Limit("这个 CronJob 的 Job 有 parallelism/completions > 1，不自动重跑")
        return None

    def _do_rerun_cronjob(self, a):
        ns, _, name = target(a)
        job = rerun_job(self._cj, self.now)
        self.kube.write("POST", f"/apis/batch/v1/namespaces/{ns}/jobs", job)
        return {"result": f"已从 CronJob {ns}/{name} 新建 Job {job['metadata']['name']}"}

    # delete_failed_job
    def _check_delete_failed_job(self, a, ev):
        ns, _, name = target(a)
        job = self.kube.get(f"/apis/batch/v1/namespaces/{ns}/jobs/{name}")
        if ev.get("uid") and (job.get("metadata") or {}).get("uid") != ev["uid"]:
            return "Job 换了（uid 不同）"
        if not checks.job_failed(job):
            return "Job 不是失败状态"
        cj = checks.cronjob_of(job)
        if not cj:
            return "Job 不属于任何 CronJob"
        later = [j for j in self._cronjob_jobs(ns, cj) if checks.job_time(j) > checks.job_time(job)]
        if not any(checks.job_succeeded(j) for j in later):
            return "同一个 CronJob 之后还没有成功过"
        self._job_uid = (job.get("metadata") or {}).get("uid")
        return None

    def _do_delete_failed_job(self, a):
        ns, _, name = target(a)
        lines = []
        from .doctor_diag import NO_LOGS
        pods = [] if ns in NO_LOGS else self.kube.items(f"/api/v1/namespaces/{ns}/pods", labelSelector=f"job-name={name}")[:2]
        for p in pods:
            try:
                lines.append(f"--- {name_of(p)}\n" + "\n".join(self.kube.log(ns_of(p) or ns, name_of(p), tail=LOG_LINES).splitlines()[-LOG_LINES:]))
            except KubeError as e:
                lines.append(f"--- {name_of(p)}: 读不到日志（{e.code}）")
        from .doctor_diag import scrub
        saved = scrub("\n".join(lines))[-20000:] or "（没有 pod 日志，pod 可能已被清理）"
        self.kube.write("DELETE", f"/apis/batch/v1/namespaces/{ns}/jobs/{name}?propagationPolicy=Background",
                        {"kind": "DeleteOptions", "apiVersion": "v1", "propagationPolicy": "Background",
                         "preconditions": {"uid": self._job_uid}})
        return {"result": f"已删除失败的旧 Job {ns}/{name}（日志已存进事件）", "log": saved}
