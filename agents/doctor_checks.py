"""The doctor's checks (agents/doctor.py). Each check reads the cluster (or Alertmanager, or the network) and
returns findings:

  {fp, check, severity: warning|critical, target: {ns, kind, name}, summary, evidence, fix: [actions]}

`fp` is stable across runs (it never contains a pod hash or a timestamp), so an incident keeps its identity
while the pods behind it come and go. `fix` lists the tier-1 actions the playbook may take for it (empty when
there is none); agents/doctor_playbook.py decides whether they really run. A check that raises is reported
as its own finding by run_all(), never skipped."""
import calendar
import hashlib
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

from .kube import name_of, ns_of

EPHEMERAL_TAINT = "example.com/ephemeral"
BAD_WAITING = ("CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError")
PENDING_AFTER = 600   # Pending > 10 min
NOTREADY_AFTER = 600  # Running but not Ready > 10 min
WORKLOAD_AFTER = 900  # ready < desired > 15 min
ARGO_AFTER = 900
CERT_DAYS = 14
RESTART_SPIKE = 3
LIMA_AFTER = 600  # a Lima node NotReady this long gets a lima_restart proposal
FS_WARN, FS_CRIT = 90, 95
FS_SKIP = {"tmpfs", "overlay", "squashfs", "nsfs", "ramfs", "devtmpfs", "autofs", "fuse"}  # and fuse.*; fuse: pmxcfs /etc/pve
HEARTBEAT_STALE = 1200
HOST_ACCESS_STALE = 3 * 3600
DEFAULT_HOST_FS_JOBS = "pve-hosts|host-node|host-node-auth"
# Down targets (review 2026-12-12): every host job, not only the node-exporter ones, so one machine that is off
# is one finding per IP whichever of its exporters Prometheus misses; *-roaming jobs never.
DOWN_JOBS = "pve-hosts|host-.*"
# Alerts a native check already covers for the object they are about (so they are not reported twice), and the
# always-firing meta alerts. Only what a check really sees: pod state, ready replicas, node readiness, and failed
# Jobs of a CronJob (KubeJobFailed is suppressed only for those: see _covered_by_check). Rollout-stuck and
# generation-mismatch alerts, KubeDaemonSetMisScheduled and KubeJobNotCompleted are never suppressed: no
# check looks at those.
IGNORED_ALERTS = {"Watchdog", "InfoInhibitor"}
# Alertmanager's own decision that nobody should hear about an alert: homelab 60-monitoring-values.yaml routes
# the *-roaming jobs (machines that may be off: mbp, ubuntu-5090, win-station, the Windows PC) to "null".
QUIET_RECEIVERS = {"null"}
OWNED_ALERTS = {
    "KubePodCrashLooping": "pods", "KubePodNotReady": "pods", "KubeContainerWaiting": "pods",
    "KubeDeploymentReplicasMismatch": "workloads", "KubeStatefulSetReplicasMismatch": "workloads",
    "KubeDaemonSetNotScheduled": "workloads", "KubeJobFailed": "cronjobs",
    "KubeNodeNotReady": "nodes", "KubeNodeUnreachable": "nodes",
}

DEFAULT_PROBES = {
    "http": [{"url": "https://whoami.example.com", "expect": 200},
             {"url": "https://vault.dev.example.com/v1/sys/health", "expect": 200},
             {"url": "https://home.dev.example.com/healthz", "expect": 200},
             {"url": "https://git.dev.example.com/api/healthz", "expect": 200}],
}  # no DNS probes: the ambient mesh captures port 53, so a probe from the pod would not test AdGuard


def fp(*parts):
    return hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()[:16]


def ts(s):
    """RFC 3339 (2026-12-11T10:00:00Z) -> epoch seconds, None when absent or unparsable."""
    if not isinstance(s, str) or len(s) < 19:
        return None
    try:
        return calendar.timegm(time.strptime(s[:19], "%Y-%m-%dT%H:%M:%S"))
    except ValueError:
        return None


def finding(check, severity, ns, kind, name, summary, evidence=None, key=None, fix=None, **extra):
    return {"fp": fp(check, ns, kind, key or name), "check": check, "severity": severity,
            "target": {"ns": ns or "", "kind": kind, "name": name}, "summary": summary[:300],
            "evidence": evidence or {}, "fix": fix or [], **extra}


def cond(obj, ctype):
    for c in (obj.get("status") or {}).get("conditions") or []:
        if c.get("type") == ctype:
            return c
    return None


def owners(obj):
    return [(o.get("kind"), o.get("name"), o.get("uid")) for o in (obj.get("metadata") or {}).get("ownerReferences") or []]


class Ctx:
    """What a run's checks share: the client, the time, the doctor state (since-times, restart counts) and
    cached lists (pods and replicasets are read once and used by several checks)."""

    def __init__(self, kube, now, state, cfg):
        self.kube, self.now, self.state, self.cfg = kube, now, state, cfg
        self.notes = []
        self._cache = {}
        self.seen_since = set()
        # from the hub (agents/doctor.py): the approvals task's latest host access probe per host, and when
        # the first probe was handed out
        self.host_access, self.host_probe_first = {}, None
        self.check_status = {}  # run_all(): each check's status as it finishes ("ok" or the error)

    def host_unusable(self, host):
        """Why no host action should be proposed for `host` (its last SSH access probe failed), or None."""
        r = self.host_access.get(host) if isinstance(self.host_access, dict) else None
        if isinstance(r, dict) and r.get("ok") is False:
            from .doctor_hosts import NOT_INSTALLED
            err = str(r.get("error") or "")
            if err == NOT_INSTALLED:
                return "主机动作还没装（homelab scripts/setup_doctor_hostaction.py）"
            return f"doctor 上次连 {host} 失败（{err[:120]}）"
        return None

    def list(self, path, **q):
        key = (path, tuple(sorted(q.items())))
        if key not in self._cache:
            self._cache[key] = self.kube.items(path, **q)
        return self._cache[key]

    def since(self, key, k8s_ts=None):
        """When a condition was first seen bad: the cluster's own timestamp when it has one, else the first
        run that saw it (kept in the doctor state)."""
        self.seen_since.add(key)
        s = self.state.setdefault("since", {})
        s.setdefault(key, self.now)
        return min(x for x in (k8s_ts, s[key]) if x is not None)

    def ephemeral_nodes(self):
        """{name: labels} of every ephemeral node (taint example.com/ephemeral): those in the node list, those seen
        before (kept in the doctor state, so a node that is gone from the list is still known) and those named
        in the config (ephemeral_nodes)."""
        if "eph" not in self._cache:
            known = self.state.setdefault("ephemeral_nodes", {})
            for n in self.list("/api/v1/nodes"):
                if is_ephemeral(n):
                    known[name_of(n)] = dict((n.get("metadata") or {}).get("labels") or {})
                else:
                    known.pop(name_of(n), None)
            for name in self.cfg.get("ephemeral_nodes") or []:
                known.setdefault(name, {})
            self._cache["eph"] = {k: {"kubernetes.io/hostname": k, **(v or {})} for k, v in known.items()}
        return self._cache["eph"]

    def down_ephemeral_nodes(self):
        """Names of the ephemeral nodes that are NotReady or absent from the node list (switched off)."""
        if "down_eph" not in self._cache:
            present = {name_of(n): n for n in self.list("/api/v1/nodes")}
            down = set()
            for name in self.ephemeral_nodes():
                n = present.get(name)
                if n is None or (cond(n, "Ready") or {}).get("status") != "True":
                    down.add(name)
            self._cache["down_eph"] = down
        return self._cache["down_eph"]

    def only_down_ephemeral(self, pod_spec):
        """True when a pod spec's nodeSelector and required node affinity can only match ephemeral nodes, and
        one of those is down: it cannot run anywhere else while that node is off."""
        down = self.down_ephemeral_nodes()
        if not down:
            return False
        eph = self.ephemeral_nodes()
        others = [n for n in self.list("/api/v1/nodes") if name_of(n) not in eph]
        if any(node_matches(pod_spec, name_of(n), (n.get("metadata") or {}).get("labels") or {}) for n in others):
            return False
        return any(node_matches(pod_spec, name, eph[name]) for name in down)

    def rs_owner(self, ns, rs_name):
        """ReplicaSet -> (kind, name) of its Deployment, or None."""
        for rs in self.list("/apis/apps/v1/replicasets"):
            if ns_of(rs) == ns and name_of(rs) == rs_name:
                for kind, name, _ in owners(rs):
                    if kind == "Deployment":
                        return kind, name
        return None

    def top_owner(self, pod):
        """The controller a pod belongs to, as (kind, name): Deployment, DaemonSet, StatefulSet, CronJob/Job,
        ReplicaSet (no Deployment) or None (a bare pod)."""
        ns = ns_of(pod)
        for kind, name, _ in owners(pod):
            if kind == "ReplicaSet":
                return self.rs_owner(ns, name) or (kind, name)
            if kind == "Job":
                for j in self.list("/apis/batch/v1/jobs"):
                    if ns_of(j) == ns and name_of(j) == name:
                        for k2, n2, _ in owners(j):
                            if k2 == "CronJob":
                                return k2, n2
                return kind, name
            return kind, name
        return None


def is_ephemeral(node):
    return any(t.get("key") == EPHEMERAL_TAINT for t in (node.get("spec") or {}).get("taints") or [])


def _expr_ok(e, value, present):
    op, vals = e.get("operator"), e.get("values") or []
    if op == "In":
        return present and value in vals
    if op == "NotIn":
        return not present or value not in vals
    if op == "Exists":
        return present
    if op == "DoesNotExist":
        return not present
    if op in ("Gt", "Lt") and present and vals:
        try:
            return int(value) > int(vals[0]) if op == "Gt" else int(value) < int(vals[0])
        except ValueError:
            return False
    return False


def node_matches(pod_spec, name, labels):
    """Whether a node (name, labels) satisfies a pod spec's nodeSelector and requiredDuringScheduling node
    affinity (terms ORed, expressions ANDed). Taints and tolerations are not considered."""
    spec = pod_spec or {}
    for k, v in (spec.get("nodeSelector") or {}).items():
        if labels.get(k) != v:
            return False
    req = (((spec.get("affinity") or {}).get("nodeAffinity") or {})
           .get("requiredDuringSchedulingIgnoredDuringExecution") or {})
    terms = req.get("nodeSelectorTerms") or []
    if not terms:
        return True
    for t in terms:
        exprs, fields = t.get("matchExpressions") or [], t.get("matchFields") or []
        if not exprs and not fields:
            continue  # an empty term matches nothing
        if all(e.get("key") == "metadata.name" for e in fields) and \
                all(_expr_ok(e, labels.get(e.get("key")), e.get("key") in labels) for e in exprs) and \
                all(_expr_ok(e, name, True) for e in fields):
            return True
    return False


# --- nodes ---------------------------------------------------------------------------------------------

def check_nodes(c):
    out = []
    present = {name_of(n) for n in c.list("/api/v1/nodes")}
    for name in sorted(c.down_ephemeral_nodes() - present):
        c.notes.append(f"节点 {name} 不在节点列表里（ephemeral，可能关机了，不算故障）")
    for n in c.list("/api/v1/nodes"):
        ready = cond(n, "Ready") or {}
        if ready.get("status") == "True":
            continue
        if is_ephemeral(n):
            c.notes.append(f"节点 {name_of(n)} 不在线（ephemeral，可能关机了，不算故障）")
            continue
        fix, manual = [], []
        lima = (c.cfg.get("lima_nodes") or {}).get(name_of(n)) if isinstance(c.cfg.get("lima_nodes"), dict) else None
        if isinstance(lima, dict) and lima.get("host") and lima.get("instance"):
            since = c.since(f"node:{name_of(n)}", ts(ready.get("lastTransitionTime")))
            why_not = c.host_unusable(str(lima["host"]))
            if c.now - since >= LIMA_AFTER and why_not:
                manual = [f"这是 {lima['host']} 上的 Lima VM {lima['instance']}：没有提议 lima_restart，因为{why_not}；"
                          "人工检查 socket_vmnet 和 limactl list"]
            elif c.now - since >= LIMA_AFTER:
                # the Mac mini's socket_vmnet dies and the VM loses its network while limactl still says Running
                fix = [{"type": "lima_restart", "args": {"host": lima["host"], "instance": lima["instance"]}}]
                manual = [f"这是 {lima['host']} 上的 Lima VM {lima['instance']}：常见原因是 socket_vmnet 挂了；"
                          "批准 lima_restart 后 doctor 会先确认节点仍然 NotReady，再让主机检查后重启 VM"]
        out.append(finding("nodes", "critical", "", "Node", name_of(n), f"节点 {name_of(n)} 不是 Ready（{ready.get('reason') or ready.get('status') or '未知'}）",
                           {"reason": ready.get("reason"), "message": ready.get("message"), "since": ready.get("lastTransitionTime")},
                           fix=fix, **({"manual": manual} if manual else {})))
    return out


# --- pods ----------------------------------------------------------------------------------------------

def _statuses(pod):
    st = pod.get("status") or {}
    return (st.get("initContainerStatuses") or []) + (st.get("containerStatuses") or [])


def pod_problem(pod, now):
    """(class, reason) of what is wrong with a pod right now, or None. Classes: crash (CrashLoopBackOff,
    Failed, Unknown), image (ImagePullBackOff, ErrImagePull), config (CreateContainerConfigError), pending,
    notready."""
    st = pod.get("status") or {}
    phase = st.get("phase")
    if phase == "Succeeded" or (pod.get("metadata") or {}).get("deletionTimestamp"):
        return None
    if phase in ("Failed", "Unknown"):
        return "crash", st.get("reason") or phase
    for cs in _statuses(pod):
        w = (cs.get("state") or {}).get("waiting") or {}
        r = w.get("reason")
        if r in BAD_WAITING:
            return {"CrashLoopBackOff": "crash", "CreateContainerConfigError": "config"}.get(r, "image"), r
    created = ts((pod.get("metadata") or {}).get("creationTimestamp")) or now
    if phase == "Pending" and now - created > PENDING_AFTER:
        sched = cond(pod, "PodScheduled") or {}
        return "pending", sched.get("reason") or "Pending"
    if phase == "Running":
        ready = cond(pod, "Ready") or {}
        if ready.get("status") != "True":
            since = ts(ready.get("lastTransitionTime")) or created
            if now - since > NOTREADY_AFTER:
                return "notready", ready.get("reason") or "NotReady"
    return None


def pod_evidence(pod):
    st = pod.get("status") or {}
    cs = []
    for s in _statuses(pod):
        term = ((s.get("lastState") or {}).get("terminated") or {})
        cs.append({"name": s.get("name"), "ready": s.get("ready"), "restarts": s.get("restartCount", 0),
                   "state": list((s.get("state") or {}).keys())[:1],
                   "waiting": ((s.get("state") or {}).get("waiting") or {}).get("reason"),
                   "last_termination": {k: term.get(k) for k in ("reason", "exitCode", "finishedAt")} if term else None})
    return {"uid": (pod.get("metadata") or {}).get("uid"), "phase": st.get("phase"), "reason": st.get("reason"),
            "node": (pod.get("spec") or {}).get("nodeName"), "containers": cs,
            "conditions": [{k: x.get(k) for k in ("type", "status", "reason", "message")} for x in st.get("conditions") or []]}


def _owner_label(o):
    return f"{o[0]}/{o[1]}" if o else "无控制器"


RESTART_CLASSES = ("crash", "notready")  # the pod problems a restart may fix (pods and workloads checks)
CLASS_ORDER = ("crash", "config", "image", "notready", "pending")  # which problem names a mixed group


def restartable(pod, now):
    """A pod the doctor may propose restart_pod for: its problem is crash or notready, and its direct
    controller is a ReplicaSet, DaemonSet or StatefulSet."""
    prob = pod_problem(pod, now)
    direct = owners(pod)[0][0] if owners(pod) else None
    return bool(prob) and prob[0] in RESTART_CLASSES and direct in ("ReplicaSet", "DaemonSet", "StatefulSet")


def check_pods(c):
    out, counts = [], {}
    prev = c.state.get("restarts") or {}
    down = c.down_ephemeral_nodes()
    grouped = {}
    for p in c.list("/api/v1/pods"):
        meta = p.get("metadata") or {}
        uid, ns, name = meta.get("uid"), ns_of(p), name_of(p)
        total = sum(int(s.get("restartCount") or 0) for s in _statuses(p))
        if uid:
            counts[uid] = total
        if (p.get("spec") or {}).get("nodeName") in down:
            continue  # its node is the ephemeral desktop, switched off
        owner = c.top_owner(p)
        direct = owners(p)[0][0] if owners(p) else None
        if direct == "Job" and (p.get("status") or {}).get("phase") == "Failed":
            continue  # a failed Job's pod: the cronjob checks own it
        prob = pod_problem(p, c.now)
        if prob and prob[0] == "pending" and c.only_down_ephemeral(p.get("spec")):
            c.notes.append(f"{ns}/{name} Pending：只能调度到关机的 ephemeral 节点（不算故障）")
            continue
        if prob:
            # one group (one incident) per controller, whatever the problem: a crash <-> notready flap or a
            # replaced pod keeps its incident
            grouped.setdefault((ns, owner or ("Pod", name)), []).append((p, prob))
        if uid in prev and total - int(prev[uid]) >= RESTART_SPIKE:
            out.append(finding("restarts", "warning", ns, "Pod", name,
                               f"{ns}/{name} 一小时内重启了 {total - int(prev[uid])} 次（{_owner_label(owner)}）",
                               {**pod_evidence(p), "restarts_before": prev[uid], "restarts_now": total},
                               key=f"{ns}/{owner[0]}/{owner[1]}" if owner else f"{ns}/Pod/{name}", owner=owner and list(owner)))
    c.state["restarts"] = counts
    for (ns, owner), pods in grouped.items():
        pods.sort(key=lambda x: CLASS_ORDER.index(x[1][0]))
        p, (klass, reason) = pods[0]
        name = name_of(p)
        restart = next((x for x, _ in pods if restartable(x, c.now)), None)
        fix = [{"type": "restart_pod", "args": {"ns": ns, "pod": name_of(restart)}}] if restart is not None else []
        same = [x for x in pods if x[1][0] in ("crash", "config")]
        sev = "critical" if klass in ("crash", "config") and len(same) > 1 else "warning"
        label = _owner_label(owner) if owner[0] != "Pod" else "无控制器"
        out.append(finding("pods", sev, ns, "Pod", name,
                           f"{ns}/{name} {reason}（{label}，共 {len(pods)} 个 pod）",
                           {**pod_evidence(p), "pods": [name_of(x) for x, _ in pods][:10],
                            "problems": sorted({x[1][0] for x in pods})},
                           key=f"{ns}/{owner[0]}/{owner[1]}", fix=fix, owner=list(owner) if owner[0] != "Pod" else None))
    return out


# --- workloads -----------------------------------------------------------------------------------------

def _owned_pods(c, ns, kind, uid, name):
    """Pods of a Deployment (through its ReplicaSets), DaemonSet or StatefulSet."""
    rs = {r["metadata"]["uid"] for r in c.list("/apis/apps/v1/replicasets")
          if ns_of(r) == ns and any(o[0] == "Deployment" and o[2] == uid for o in owners(r))} if kind == "Deployment" else set()
    out = []
    for p in c.list("/api/v1/pods"):
        if ns_of(p) != ns:
            continue
        for k, n, u in owners(p):
            if (kind == "Deployment" and k == "ReplicaSet" and u in rs) or (kind != "Deployment" and k == kind and u == uid):
                out.append(p)
    return out


def check_workloads(c):
    out = []
    down = c.down_ephemeral_nodes()
    for kind, path in (("Deployment", "/apis/apps/v1/deployments"), ("StatefulSet", "/apis/apps/v1/statefulsets"),
                       ("DaemonSet", "/apis/apps/v1/daemonsets")):
        for w in c.list(path):
            meta, st, spec = w.get("metadata") or {}, w.get("status") or {}, w.get("spec") or {}
            ns, name = ns_of(w), name_of(w)
            pods = _owned_pods(c, ns, kind, meta.get("uid"), name)
            if kind == "DaemonSet":
                desired = int(st.get("desiredNumberScheduled") or 0)
                ready = int(st.get("numberReady") or 0)
            else:
                desired = int(spec.get("replicas") if spec.get("replicas") is not None else 1)
                ready = int(st.get("readyReplicas") or 0)
            key = f"workload:{ns}/{kind}/{name}"
            if desired <= 0 or ready >= desired:
                continue
            # the shortfall the switched-off ephemeral node causes is not a fault: its pods bound to that node,
            # its Pending pods that can only run there, and all of a workload that can only run there
            tmpl = ((spec.get("template") or {}).get("spec")) or {}
            if c.only_down_ephemeral(tmpl):
                c.notes.append(f"{kind} {ns}/{name} 就绪 {ready}/{desired}：只能跑在关机的 ephemeral 节点上（不算故障）")
                continue
            excused = sum(1 for p in pods if (p.get("spec") or {}).get("nodeName") in down
                          or ((p.get("status") or {}).get("phase") == "Pending" and c.only_down_ephemeral(p.get("spec"))))
            if excused and ready + excused >= desired:
                c.notes.append(f"{kind} {ns}/{name} 就绪 {ready}/{desired}：缺的 {desired - ready} 个在关机的 ephemeral 节点上（不算故障）")
                continue
            desired -= excused
            k8s = None
            if kind == "Deployment":
                av = cond(w, "Available") or {}
                k8s = ts(av.get("lastTransitionTime")) if av.get("status") == "False" else None
            since = c.since(key, k8s)
            if c.now - since <= WORKLOAD_AFTER:
                continue
            bad = [p for p in pods if pod_problem(p, c.now) and (p.get("spec") or {}).get("nodeName") not in down]
            # the same rule as the pods check: only crash / notready pods of a ReplicaSet or DaemonSet (the 6 h
            # limit is per controller owner, agents/doctor_playbook.py)
            restart = [p for p in bad if restartable(p, c.now)]
            fix = []
            if restart and kind in ("Deployment", "DaemonSet"):
                fix = [{"type": "restart_pod", "args": {"ns": ns, "pod": name_of(restart[0])}}]
            out.append(finding("workloads", "critical" if ready == 0 else "warning", ns, kind, name,
                               f"{kind} {ns}/{name} 就绪 {ready}/{desired}，已持续 {int((c.now - since) // 60)} 分钟",
                               {"desired": desired, "ready": ready, "since": int(since),
                                "conditions": [{k: x.get(k) for k in ("type", "status", "reason", "message")} for x in st.get("conditions") or []],
                                "bad_pods": [name_of(p) for p in bad][:10]}, fix=fix))
    return out


# --- cronjobs ------------------------------------------------------------------------------------------

def job_failed(j):
    return (cond(j, "Failed") or {}).get("status") == "True"


def job_succeeded(j):
    return (cond(j, "Complete") or {}).get("status") == "True" or (cond(j, "SuccessCriteriaMet") or {}).get("status") == "True"


def job_time(j):
    meta, st = j.get("metadata") or {}, j.get("status") or {}
    return ts(st.get("startTime")) or ts(meta.get("creationTimestamp")) or 0


def cronjob_of(j):
    return next((n for k, n, _ in owners(j) if k == "CronJob"), None)


def jobs_by_cronjob(c):
    groups = {}
    for j in c.list("/apis/batch/v1/jobs"):
        cj = cronjob_of(j)
        if cj:
            groups.setdefault((ns_of(j), cj), []).append(j)
    for g in groups.values():
        g.sort(key=job_time)
    return groups


def check_cronjobs(c):
    out = []
    suspended = {(ns_of(cj), name_of(cj)) for cj in c.list("/apis/batch/v1/cronjobs") if (cj.get("spec") or {}).get("suspend")}
    for (ns, cj), jobs in jobs_by_cronjob(c).items():
        latest = jobs[-1]
        if job_failed(latest) and (ns, cj) not in suspended:
            fc = cond(latest, "Failed") or {}
            out.append(finding("cronjobs", "warning", ns, "CronJob", cj,
                               f"CronJob {ns}/{cj} 最近一次运行失败（{name_of(latest)}：{fc.get('reason') or 'Failed'}）",
                               {"job": name_of(latest), "job_uid": (latest.get("metadata") or {}).get("uid"),
                                "reason": fc.get("reason"), "message": fc.get("message")},
                               fix=[{"type": "rerun_cronjob", "args": {"ns": ns, "name": cj}}]))
        for i, j in enumerate(jobs):
            if job_failed(j) and any(job_succeeded(n) for n in jobs[i + 1:]):
                out.append(finding("stale_jobs", "warning", ns, "Job", name_of(j),
                                   f"{ns}/{name_of(j)} 失败了，但 CronJob {cj} 之后已经成功过（旧的失败 Job 让 KubeJobFailed 一直响）",
                                   {"cronjob": cj, "uid": (j.get("metadata") or {}).get("uid")},
                                   fix=[{"type": "delete_failed_job", "args": {"ns": ns, "job": name_of(j)}}], owner=["CronJob", cj]))
    return out


# --- Argo CD -------------------------------------------------------------------------------------------

def check_argo(c):
    out = []
    for a in c.list("/apis/argoproj.io/v1alpha1/applications"):
        st = a.get("status") or {}
        sync, health = (st.get("sync") or {}).get("status"), (st.get("health") or {}).get("status")
        if sync == "Synced" and health == "Healthy":
            continue
        name = name_of(a)
        since = c.since(f"argo:{name}", ts((st.get("health") or {}).get("lastTransitionTime")) if health != "Healthy" else None)
        if c.now - since <= ARGO_AFTER:
            continue
        op = st.get("operationState") or {}
        out.append(finding("argocd", "critical" if health in ("Degraded", "Missing") else "warning", ns_of(a) or "argocd",
                           "Application", name, f"Argo CD 应用 {name}：{sync or '未知'} / {health or '未知'}，超过 15 分钟",
                           {"sync": sync, "health": health, "destination": (a.get("spec") or {}).get("destination"),
                            "operation": {"phase": op.get("phase"), "message": op.get("message")},
                            "conditions": [{k: x.get(k) for k in ("type", "message")} for x in st.get("conditions") or []][:5],
                            "unhealthy": [{k: r.get(k) for k in ("kind", "namespace", "name")} | {"health": (r.get("health") or {}).get("status")}
                                          for r in st.get("resources") or []
                                          if (r.get("health") or {}).get("status") not in (None, "Healthy")][:10]}))
    return out


# --- certificates --------------------------------------------------------------------------------------

def check_certs(c):
    out = []
    for cert in c.list("/apis/cert-manager.io/v1/certificates"):
        st = cert.get("status") or {}
        ns, name = ns_of(cert), name_of(cert)
        ready = cond(cert, "Ready") or {}
        after = ts(st.get("notAfter"))
        days = None if after is None else (after - c.now) / 86400
        if ready.get("status") != "True":
            out.append(finding("certs", "critical" if days is not None and days < 3 else "warning", ns, "Certificate", name,
                               f"证书 {ns}/{name} 不是 Ready（{ready.get('reason') or '未知'}）",
                               {"reason": ready.get("reason"), "message": ready.get("message"), "notAfter": st.get("notAfter")}))
        elif days is not None and days < CERT_DAYS:
            out.append(finding("certs", "critical" if days < 3 else "warning", ns, "Certificate", name,
                               f"证书 {ns}/{name} {max(0, int(days))} 天后过期",
                               {"notAfter": st.get("notAfter"), "renewalTime": st.get("renewalTime")}, key=f"{name}:expiry"))
    return out


# --- Alertmanager --------------------------------------------------------------------------------------

def _covered_by_check(c, alertname, labels):
    """An alert a native check already reports for the same object."""
    if alertname == "TargetDown":
        # a host job the hosts check reads, and only when that check really ran fine this run (it runs before
        # this one: run_all) with Prometheus configured: otherwise the alert is the only report of the outage
        return bool(c.cfg.get("prometheus_url")) and c.check_status.get("hosts") == "ok" and down_job(labels.get("job", ""))
    if alertname not in OWNED_ALERTS:
        return False
    if alertname == "KubeJobFailed":  # only the failed Jobs of a CronJob are the cronjobs check's
        ns, jname = labels.get("namespace", ""), labels.get("job_name", "")
        return any(ns_of(j) == ns and name_of(j) == jname and cronjob_of(j) for j in c.list("/apis/batch/v1/jobs"))
    return True


def check_alerts(c):
    url = c.cfg.get("alertmanager_url") or ""
    if not url:
        c.notes.append("没有配置 ALERTMANAGER_URL，跳过告警检查")
        return []
    with urllib.request.urlopen(url.rstrip("/") + "/api/v2/alerts?active=true&silenced=false&inhibited=false", timeout=15) as r:
        alerts = json.load(r)
    out = []
    down = c.down_ephemeral_nodes()
    for a in alerts if isinstance(alerts, list) else []:
        labels = a.get("labels") or {}
        name, sev = labels.get("alertname", ""), labels.get("severity")
        if sev not in ("warning", "critical") or name in IGNORED_ALERTS or _covered_by_check(c, name, labels):
            continue
        receivers = {r.get("name") for r in a.get("receivers") or [] if isinstance(r, dict)}
        if receivers and receivers <= QUIET_RECEIVERS:
            continue
        where = " ".join(str(labels.get(k, "")) for k in ("node", "instance", "kubernetes_node", "nodename"))
        if any(d and d in where for d in down):
            continue  # about the switched-off ephemeral node
        ann = a.get("annotations") or {}
        ns = labels.get("namespace", "")
        out.append(finding("alerts", sev, ns, "Alert", name,
                           f"告警 {name}：{(ann.get('summary') or ann.get('description') or '')[:200]}",
                           {"labels": labels, "annotations": {k: v for k, v in ann.items() if k in ("summary", "description", "runbook_url")},
                            "startsAt": a.get("startsAt")},
                           key=a.get("fingerprint") or json.dumps(labels, sort_keys=True)))
    return out


# --- Vault ---------------------------------------------------------------------------------------------

def check_vault(c):
    out = []
    for p in c.kube.items("/api/v1/namespaces/vault/pods", labelSelector="vault-sealed=true"):
        out.append(finding("vault", "critical", "vault", "Pod", name_of(p), f"Vault {name_of(p)} 处于 sealed 状态",
                           {"phase": (p.get("status") or {}).get("phase")},
                           manual=["Vault 被 seal 了：按 homelab 的 Vault runbook 手动 unseal（doctor 不会自动 unseal）",
                                   "unseal 之后确认 vault-sealed 标签变为 false，再看依赖 Vault 的应用（external-secrets 等）是否恢复"]))
    return out


# --- probes --------------------------------------------------------------------------------------------

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def http_status(url, timeout=10):
    opener = urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(urllib.request.Request(url, headers={"User-Agent": "homelab-doctor"}), timeout=timeout) as r:
            return r.status, None
    except urllib.error.HTTPError as e:
        e.close()
        return e.code, None
    except (urllib.error.URLError, OSError, ValueError) as e:
        return None, f"{type(e).__name__}: {getattr(e, 'reason', e)}"[:200]


def check_probes(c, http=http_status):
    probes = c.cfg.get("probes") or DEFAULT_PROBES
    out = []
    for p in probes.get("http") or []:
        code, err = http(p["url"])
        if code != int(p.get("expect", 200)):
            out.append(finding("probes", "critical", "", "Probe", p["url"],
                               f"{p['url']} 回答 {code if code is not None else err}，期望 {p.get('expect', 200)}",
                               {"status": code, "error": err}))
    return out


# --- hosts (Prometheus) ----------------------------------------------------------------------------------

def host_fs_jobs(cfg):
    """The job regex of the hosts check (cfg host_fs_jobs). Only plain names, | . * and -: it goes into PromQL."""
    jobs = cfg.get("host_fs_jobs") or DEFAULT_HOST_FS_JOBS
    if not isinstance(jobs, str) or not re.fullmatch(r"[A-Za-z0-9_|.*-]{1,200}", jobs):
        raise ValueError("doctor-config host_fs_jobs 不合规")
    return jobs


def host_job(cfg, job):
    """Whether a Prometheus job is one the hosts check reads filesystems of (never a *-roaming one: those may be off)."""
    return bool(job) and not job.endswith("-roaming") and re.fullmatch(host_fs_jobs(cfg), job) is not None


def down_job(job):
    """Whether a job's down targets are the hosts check's: pve-hosts and every host-* job, never *-roaming."""
    return isinstance(job, str) and bool(job) and not job.endswith("-roaming") and re.fullmatch(DOWN_JOBS, job) is not None


def prom_query(url, q, timeout=15):
    """An instant query -> the result vector [{metric, value: [ts, "v"]}]. Raises on any failure."""
    with urllib.request.urlopen(url.rstrip("/") + "/api/v1/query?" + urllib.parse.urlencode({"query": q}), timeout=timeout) as r:
        body = json.load(r)
    if body.get("status") != "success" or (body.get("data") or {}).get("resultType") != "vector":
        raise RuntimeError(f"Prometheus 查询失败：{str(body.get('error') or body.get('status'))[:160]}")
    return body["data"]["result"]


def _val(r):
    try:
        return float((r.get("value") or [0, "nan"])[1])
    except (TypeError, ValueError):
        return float("nan")


def _ip(instance):
    return str(instance).rsplit(":", 1)[0] if re.fullmatch(r"[0-9.]+:[0-9]+", str(instance)) else str(instance)


def _finite(x):
    return isinstance(x, float) and math.isfinite(x)


def host_ip(cfg, instance):
    """The IP of a target: the address of `ip:port`, or the IP doctor-config's `hosts` gives a named instance
    (pve-hosts relabels its targets to pve01/pve02)."""
    i = _ip(instance)
    h = (cfg.get("hosts") or {}).get(i) if isinstance(cfg.get("hosts"), dict) else None
    if isinstance(h, dict) and isinstance(h.get("ip"), str):
        return h["ip"]
    return i


def check_hosts(c):
    """Hosts from outside the cluster: full filesystems (node-exporter jobs in host_fs_jobs), down targets (every
    host job, one finding per IP), the pve02 heartbeat (fresh, has its webhook, posts work), and the approvals
    task's SSH access probe. *-roaming jobs never produce findings."""
    out = _host_access(c)
    url = c.cfg.get("prometheus_url") or ""
    if not url:
        c.notes.append("没有配置 PROMETHEUS_URL，跳过主机检查")
        return out
    jobs = host_fs_jobs(c.cfg)
    sel = f'job=~"{jobs}"'
    q = lambda expr: prom_query(url, expr)  # noqa: E731 - any failure raises: the check is `error`
    out += _filesystems(c, q, sel)
    out += _down_targets(c, q)
    # the heartbeat on pve02 (homelab hosts/pve02/heartbeat): node-exporter textfile metric. heartbeat_check
    # false in doctor-config turns this part off (after homelab scripts/setup_heartbeat.py --remove)
    if c.cfg.get("heartbeat_check") is False:
        return out
    hb = q("time() - homelab_heartbeat_last_run_timestamp_seconds")
    hb_inst = str(c.cfg.get("heartbeat_instance") or "pve02")
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,100}", hb_inst):
        raise ValueError("doctor-config heartbeat_instance 不合规")
    if hb:
        age = min(_val(r) for r in hb)
        if age > HEARTBEAT_STALE:
            out.append(finding("hosts", "warning", "", "Heartbeat", "homelab-heartbeat",
                               f"外部心跳停了：上次运行在 {int(age // 60)} 分钟前", {"age_seconds": int(age)}, key="heartbeat",
                               manual=["在 pve02 上看 systemctl status homelab-heartbeat.timer 和 journalctl -u homelab-heartbeat"]))
        else:
            # it runs, but can it tell anyone? (homelab-heartbeat.py writes both 0/1)
            for metric, key, text, step in (
                    ("homelab_heartbeat_webhook_missing", "heartbeat-webhook", "外部心跳在跑，但没有 Slack webhook：出事了它发不出消息",
                     "在笔记本上重跑 homelab scripts/setup_heartbeat.py（它把 webhook 装到 /etc/homelab-heartbeat/webhook）"),
                    ("homelab_heartbeat_post_failed", "heartbeat-post", "外部心跳在跑，但上一次发 Slack 失败了（下一轮重试）",
                     "在 pve02 上看 journalctl -u homelab-heartbeat：webhook 是否失效、pve02 能否解析 hooks.slack.com")):
                if any(_val(r) == 1 for r in q(f"{metric} == 1")):
                    out.append(finding("hosts", "warning", "", "Heartbeat", "homelab-heartbeat", text, {"metric": metric},
                                       key=key, manual=[step]))
    elif any(_val(r) == 1 for r in q(f'up{{job="pve-hosts",instance="{hb_inst}"}}')):
        out.append(finding("hosts", "warning", "", "Heartbeat", "homelab-heartbeat",
                           f"外部心跳停了：{hb_inst} 在线，但没有心跳指标", {"metric": "missing"}, key="heartbeat",
                           manual=["在 pve02 上看 homelab-heartbeat 是否装了、textfile 目录是否是 node-exporter 读的那个"]))
    return out


def _filesystems(c, q, sel):
    """Full real, writable filesystems. Sizes that are not finite or not positive are skipped; ZFS datasets
    share their pool's free space, so a pool is one finding (its fullest dataset), not one per dataset."""
    out = []
    size, avail, ro = (q(f"node_filesystem_{m}{{{sel}}}") for m in ("size_bytes", "avail_bytes", "readonly"))
    key = lambda r: tuple((r.get("metric") or {}).get(k, "") for k in ("job", "instance", "device", "mountpoint", "fstype"))  # noqa: E731
    avail_by, ro_by = {key(r): _val(r) for r in avail}, {key(r): _val(r) for r in ro}
    worst = {}  # (instance, mountpoint or zfs pool) -> (used, metric, total, free)
    for r in sorted(size, key=key):
        m = r.get("metric") or {}
        job, inst, mp, fstype = m.get("job", ""), m.get("instance", ""), m.get("mountpoint", ""), m.get("fstype", "")
        if not host_job(c.cfg, job) or fstype in FS_SKIP or fstype.startswith("fuse.") or ro_by.get(key(r), 0) != 0:
            continue
        total, free = _val(r), avail_by.get(key(r))
        if not _finite(total) or total <= 0 or not _finite(free) or free < 0:
            continue
        used = 100 * (1 - free / total)
        unit = (inst, "zfs:" + str(m.get("device") or "").split("/")[0]) if fstype == "zfs" else (inst, mp)
        if unit not in worst or used > worst[unit][0]:
            worst[unit] = (used, m, total, free)
    for (inst, what), (used, m, total, free) in sorted(worst.items()):
        if used < FS_WARN:
            continue
        mp, fstype, job = m.get("mountpoint", ""), m.get("fstype", ""), m.get("job", "")
        host = m.get("host") or inst
        pool = what[4:] if what.startswith("zfs:") else None
        where = f"ZFS 池 {pool}（最满的数据集 {mp}）" if pool else mp
        out.append(finding("hosts", "critical" if used >= FS_CRIT else "warning", "", "Filesystem",
                           f"{host}:{'zfs:' + pool if pool else mp}", f"主机 {host} 的 {where} 已用 {used:.0f}%（{fstype}）",
                           {"instance": inst, "job": job, "mountpoint": mp, "fstype": fstype, "device": m.get("device"),
                            "pool": pool, "used_percent": round(used, 1), "size_bytes": int(total), "avail_bytes": int(free)},
                           key=f"fs:{inst}:{what}",
                           manual=[f"登录 {host} 看 {'zpool list ' + pool + ' 和 zfs list -o space ' + pool if pool else mp + ' 下哪些目录占空间（du -xh -d1 ' + mp + ' | sort -h）'}",
                                   "清理或扩容由人来做：doctor 不删除任何数据"]))
    return out


def _down_targets(c, q):
    """Targets with no successful scrape for 10 minutes, one finding per IP (all its down jobs in evidence). A
    guest in host_guests gets a pve_guest_start proposal, unless its Proxmox host is down too (then the host's
    finding names it and it has none of its own) or the host's last access probe failed."""
    out = []
    rows = [r for r in q(f'max_over_time(up{{job=~"{DOWN_JOBS}"}}[10m]) == 0') if down_job((r.get("metric") or {}).get("job", ""))]
    guests = c.cfg.get("host_guests") if isinstance(c.cfg.get("host_guests"), dict) else {}
    hosts_cfg = c.cfg.get("hosts") if isinstance(c.cfg.get("hosts"), dict) else {}
    by_ip = {}
    for r in rows:
        m = r.get("metric") or {}
        by_ip.setdefault(host_ip(c.cfg, m.get("instance", "")), []).append(m)
    down_ids = set()
    for ip, ms in by_ip.items():
        down_ids |= {ip} | {m.get("instance", "") for m in ms} | {m.get("host", "") for m in ms}
        g = guests.get(ip)
        if isinstance(g, dict) and g.get("name"):
            down_ids.add(g["name"])
    down_ids.discard("")
    host_of_ip = {h.get("ip"): name for name, h in hosts_cfg.items() if isinstance(h, dict)}
    down_hosts = {host_of_ip[ip] for ip in by_ip if ip in host_of_ip}  # Proxmox hosts (and the Mac mini) that are down
    folded = {}  # down host -> [guest names on it that are down too]
    for ip in by_ip:
        g = guests.get(ip)
        if isinstance(g, dict) and g.get("host") in down_hosts:
            folded.setdefault(g["host"], []).append(str(g.get("name") or ip))
    for ip in sorted(by_ip):
        ms = sorted(by_ip[ip], key=lambda m: (m.get("job", ""), m.get("instance", "")))
        g = guests.get(ip) if isinstance(guests.get(ip), dict) else None
        if g and g.get("host") in down_hosts:
            continue  # folded into its host's finding
        jobs = sorted({m.get("job", "") for m in ms})
        name = (g or {}).get("name") or host_of_ip.get(ip) or next((m["host"] for m in ms if m.get("host")), "") or ip
        fix, manual, extra = [], [], ""
        if host_of_ip.get(ip) in folded:
            gs = sorted(folded[host_of_ip[ip]])
            extra = f"；它上面的 guest 也一起停了：{', '.join(gs)}"
            manual.append(f"{name} 恢复后，它上面的 guest（{', '.join(gs)}）通常会跟着起来；没起来的下一轮会单独提议启动")
        if g and g.get("host") and g.get("vmid") is not None and g.get("kind") in ("qemu", "lxc"):
            why_not = c.host_unusable(str(g["host"]))
            if why_not:
                manual.append(f"没有提议启动 guest {g['vmid']}：{why_not}；人工到 {g['host']} 上检查（qm/pct status {g['vmid']}）")
            else:
                fix = [{"type": "pve_guest_start", "args": {"host": str(g["host"]), "vmid": str(g["vmid"])}}]
                manual.append(f"批准 pve_guest_start 后，{g['host']} 只在 guest {g['vmid']} 确实是 stopped 且没有 lock 时才启动它")
            needs = [str(x) for x in g.get("needs") or [] if str(x) in down_ids]
            if needs:
                extra += f"；它依赖的 {', '.join(needs)} 也停了，先启动那个"
                manual.insert(0, f"{name} 依赖 {', '.join(needs)}（例如磁盘在 TrueNAS 上）：先让依赖恢复，再启动它")
        else:
            manual.append(f"检查 {name} 是否开机、网络是否通、exporter 是否在跑（doctor 不重启物理主机）")
        out.append(finding("hosts", "critical", "", "Host", name, f"主机 {name}（{', '.join(jobs)}）10 分钟没有被 Prometheus 抓到{extra}",
                           {"ip": ip, "jobs": jobs, "instances": sorted({m.get("instance", "") for m in ms}), "guest": g,
                            "guests_down": sorted(folded.get(host_of_ip.get(ip), []))},
                           key=f"down:{ip}", fix=fix, manual=manual))
    return out


def _host_access(c):
    """The approvals task's hourly SSH probe (reported through the hub): failed or older than 3 h -> warning."""
    from .doctor_hosts import NOT_INSTALLED
    out, not_installed = [], []
    hosts = c.cfg.get("hosts") if isinstance(c.cfg.get("hosts"), dict) else {}
    acc = c.host_access if isinstance(c.host_access, dict) else {}
    for name in sorted(hosts):
        r = acc.get(name)
        if isinstance(r, dict) and r.get("ok") is False and str(r.get("error") or "") == NOT_INSTALLED \
                and c.now - float(r.get("ts") or 0) <= HOST_ACCESS_STALE:
            not_installed.append(name)  # before setup: one note below, not a warning per host
            continue
        if not isinstance(r, dict):
            if c.host_probe_first and c.now - c.host_probe_first > HOST_ACCESS_STALE:
                why = "从来没有收到探测结果"
            else:
                continue
        elif c.now - float(r.get("ts") or 0) > HOST_ACCESS_STALE:
            why = f"最近一次探测结果是 {int((c.now - float(r.get('ts') or 0)) // 3600)} 小时前的"
        elif not r.get("ok"):
            why = f"探测失败：{str(r.get('error') or '')[:160]}"
        else:
            continue
        out.append(finding("hosts", "warning", "", "HostAccess", name, f"doctor 连不上主机 {name}（主机动作不可用）：{why}",
                           {"result": r}, key=f"access:{name}",
                           manual=["确认 Secret agents/doctor-ssh 在、主机上的 authorized_keys 行和 doctor-hostaction 装好了"
                                   "（homelab scripts/setup_doctor_hostaction.py）"]))
    if not_installed:
        c.notes.append(f"主机动作还没装（{', '.join(not_installed)}）：在笔记本上运行 homelab scripts/setup_doctor_hostaction.py")
    return out


CHECKS = [("nodes", check_nodes), ("pods", check_pods), ("workloads", check_workloads), ("cronjobs", check_cronjobs),
          ("argocd", check_argo), ("certs", check_certs), ("alerts", check_alerts), ("vault", check_vault),
          ("probes", check_probes), ("hosts", check_hosts)]


def run_all(c, checks=None):
    """-> (findings, {check: "ok" | error text}). A check that raises becomes one finding of its own."""
    out, status = [], c.check_status
    todo = list(checks or CHECKS)
    # hosts before alerts: whether TargetDown is the hosts check's depends on that check having run fine
    names = [n for n, _ in todo]
    if "hosts" in names and "alerts" in names and names.index("hosts") > names.index("alerts"):
        h = todo.pop(names.index("hosts"))
        todo.insert(names.index("alerts"), h)
    for name, fn in todo:
        try:
            out += fn(c)
            status[name] = "ok"
        except Exception as e:  # noqa: BLE001 - a broken check is reported, never silently skipped
            msg = f"{type(e).__name__}: {e}"[:300]
            status[name] = msg
            out.append(finding("check_error", "warning", "", "Check", name, f"检查 {name} 出错：{msg}", {"error": msg}))
    # since-times of conditions that are no longer bad are forgotten
    c.state["since"] = {k: v for k, v in (c.state.get("since") or {}).items() if k in c.seen_since}
    return out, status


def load_config(path=None, strict=False):
    """The ConfigMap doctor-config, mounted as a file (the doctor's ServiceAccount cannot read ConfigMaps).
    strict: a file that cannot be read or parsed raises ValueError (the hub: then no host actions)."""
    path = path or os.environ.get("DOCTOR_CONFIG", "/etc/doctor/doctor.json")
    try:
        with open(path) as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict):
            raise ValueError("doctor.json is not a JSON object")
    except (OSError, ValueError) as e:
        if strict:
            raise ValueError(f"doctor-config {path}: {type(e).__name__}: {e}"[:300]) from None
        cfg = {}
    cfg.setdefault("protected_namespaces", ["vault", "kube-system", "istio-system", "istio-ingress", "metallb-system",
                                            "cert-manager", "argocd", "dns", "forgejo", "authentik", "vaultwarden"])
    cfg.setdefault("job_namespaces", ["agents", "authentik", "forgejo", "immich", "paperless", "renovate", "vault", "vaultwarden"])
    cfg.setdefault("rerun_cronjobs", ["agents/watchdog", "authentik/authentik-backup", "forgejo/forgejo-backup",
                                      "immich/second-copy", "paperless/db-dump", "paperless/second-copy", "renovate/renovate",
                                      "vault/vault-backup", "vaultwarden/vaultwarden-backup"])
    cfg.setdefault("probes", DEFAULT_PROBES)
    cfg.setdefault("ephemeral_nodes", ["ubuntu-5090"])  # also known when gone from the node list
    cfg["alertmanager_url"] = os.environ.get("ALERTMANAGER_URL", cfg.get("alertmanager_url", ""))
    cfg["prometheus_url"] = os.environ.get("PROMETHEUS_URL", cfg.get("prometheus_url", ""))
    for k in ("hosts", "host_guests", "lima_nodes", "host_services"):
        if not isinstance(cfg.get(k), dict):
            cfg[k] = {}
    cfg.setdefault("host_fs_jobs", DEFAULT_HOST_FS_JOBS)
    return cfg
