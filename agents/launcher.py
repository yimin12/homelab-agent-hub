"""Starting workers. In the cluster each task is one Kubernetes Job (own pod, own workspace, only the
Claude token); locally (tests, smoke runs) it is a subprocess. The hub calls reconcile() every round."""
import json
import os
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

from . import execq
from .safety import task_token

NS = os.environ.get("AGENTS_NAMESPACE", "agents")
IMAGE = os.environ.get("AGENTS_IMAGE", "git.dev.example.com/yimin12/homelab-agents:main")
HUB_URL = os.environ.get("HUB_URL", "http://hub.agents.svc:8080")
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "3"))
DEADLINE = int(os.environ.get("WORKER_DEADLINE_SECONDS", str(4 * 3600)))
START_ATTEMPTS = 6  # about 2.5 minutes of retries (5s·2^n) before a task that cannot start is failed
START_BACKOFF = {}  # task id -> (failed attempts, next try); in memory: a hub restart simply retries
FINISHED_STATES = ("ready", "failed", "dropped", "blocked", "waiting")  # a worker may exit after these


def job_name(task_id):
    return f"task-{task_id}"


def render_job(task_id, model="sonnet", image=IMAGE, hub=HUB_URL, deadline=DEADLINE):
    """The Job a task runs in. Isolation (D11): no service account token, non-root, read-only root fs
    except the workspace and home, resource limits, a hard deadline, cleaned up an hour after it ends.
    The only credentials are the Claude token and this task's own hub token (Secret task-<id>, created
    by the launcher next to the Job and owned by it, so Kubernetes deletes it with the Job)."""
    env = [
        {"name": "TASK_ID", "value": str(task_id)},
        {"name": "HUB_URL", "value": hub},
        {"name": "WORKER_MODEL", "value": model if model in ("sonnet", "opus", "haiku") else "sonnet"},
        {"name": "HOME", "value": "/home/agent"},
        {"name": "WORKER_DEADLINE_SECONDS", "value": str(deadline)},
        {"name": "CLAUDE_CODE_OAUTH_TOKEN", "valueFrom": {"secretKeyRef": {"name": "claude", "key": "CLAUDE_CODE_OAUTH_TOKEN"}}},
        {"name": "WORKER_TOKEN", "valueFrom": {"secretKeyRef": {"name": job_name(task_id), "key": "WORKER_TOKEN"}}},
    ]
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": job_name(task_id), "namespace": NS,
                     "labels": {"app": "agents-worker", "agents/task": str(task_id)}},
        "spec": {
            "backoffLimit": 0, "activeDeadlineSeconds": deadline, "ttlSecondsAfterFinished": 3600,
            "template": {
                "metadata": {"labels": {"app": "agents-worker", "agents/task": str(task_id)}},
                "spec": {
                    "restartPolicy": "Never", "automountServiceAccountToken": False, "enableServiceLinks": False,
                    "serviceAccountName": "agents-worker",
                    "imagePullSecrets": [{"name": "forgejo-registry"}, {"name": "ghcr-pull"}],
                    "nodeSelector": {"kubernetes.io/arch": "amd64"},
                    "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                        "fsGroup": 10001, "seccompProfile": {"type": "RuntimeDefault"}},
                    "containers": [{
                        "name": "worker", "image": image, "command": ["python3", "-m", "agents.worker"],
                        "workingDir": "/work", "env": env,
                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                            "capabilities": {"drop": ["ALL"]}},
                        "resources": {"requests": {"cpu": "100m", "memory": "256Mi"},
                                      "limits": {"cpu": "2", "memory": "2Gi", "ephemeral-storage": "4Gi"}},
                        "volumeMounts": [{"name": "work", "mountPath": "/work"}, {"name": "home", "mountPath": "/home/agent"},
                                         {"name": "tmp", "mountPath": "/tmp"}],
                    }],
                    "volumes": [{"name": "work", "emptyDir": {"sizeLimit": "3Gi"}},
                                {"name": "home", "emptyDir": {"sizeLimit": "512Mi"}},
                                {"name": "tmp", "emptyDir": {"sizeLimit": "512Mi"}}],
                },
            },
        },
    }


def render_token_secret(task_id, token, job_uid):
    return {"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
            "metadata": {"name": job_name(task_id), "namespace": NS,
                         "labels": {"app": "agents-worker", "agents/task": str(task_id)},
                         "ownerReferences": [{"apiVersion": "batch/v1", "kind": "Job", "name": job_name(task_id),
                                              "uid": job_uid, "blockOwnerDeletion": False}]},
            "stringData": {"WORKER_TOKEN": token}}


class K8sLauncher:
    """Creates Jobs (and each Job's token Secret) through the API server with the hub's ServiceAccount
    (Role: batch/jobs, secrets create/update, pods, pods/log)."""
    SA = "/var/run/secrets/kubernetes.io/serviceaccount"

    def __init__(self):
        self.secret = os.environ.get("WORKER_SECRET", "")
        self.base = f"https://{os.environ.get('KUBERNETES_SERVICE_HOST', 'kubernetes.default.svc')}:" \
                    f"{os.environ.get('KUBERNETES_SERVICE_PORT', '443')}"
        self.ctx = ssl.create_default_context(cafile=f"{self.SA}/ca.crt")
        self.image = self.own_image() or IMAGE

    def own_image(self):
        """Workers run the hub's own image, so a deploy updates both together."""
        pod = os.environ.get("POD_NAME")
        if not pod:
            return None
        code, j = self._req("GET", f"/api/v1/namespaces/{NS}/pods/{pod}")
        cs = (j.get("spec") or {}).get("containers") or [{}]
        return cs[0].get("image") if code == 200 else None

    def _req(self, method, path, body=None):
        token = open(f"{self.SA}/token").read().strip()  # re-read: projected tokens rotate
        req = urllib.request.Request(self.base + path, method=method, data=json.dumps(body).encode() if body else None,
                                     headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15, context=self.ctx) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as err:
            return err.code, {}
        except (urllib.error.URLError, OSError, ValueError) as err:  # API server unreachable: no answer
            return 599, {"error": type(err).__name__}

    def start(self, task):
        tid, name = task["id"], job_name(task["id"])
        token = task_token(self.secret, tid)
        code, j = self._req("POST", f"/apis/batch/v1/namespaces/{NS}/jobs", render_job(tid, task["model"], image=self.image))
        if code == 409:  # already exists (hub restarted between create and record)
            code, j = self._req("GET", f"/apis/batch/v1/namespaces/{NS}/jobs/{name}")
        if code >= 300:
            raise RuntimeError(f"job create failed: HTTP {code}")
        # The pod waits (CreateContainerConfigError, retried by the kubelet) until its token Secret exists.
        sec = render_token_secret(tid, token, (j.get("metadata") or {}).get("uid", ""))
        code, _ = self._req("POST", f"/api/v1/namespaces/{NS}/secrets", sec)
        if code == 409:  # left from an earlier attempt: replace, the value may have been rotated since
            code, _ = self._req("PUT", f"/api/v1/namespaces/{NS}/secrets/{name}", sec)
        if code >= 300:
            raise RuntimeError(f"token secret create failed: HTTP {code}")
        return name

    def status(self, name):
        """running | succeeded | failed | gone"""
        code, j = self._req("GET", f"/apis/batch/v1/namespaces/{NS}/jobs/{name}")
        if code == 404:
            return "gone"
        if code >= 300:
            return "running"  # unknown (API trouble): ask again next round, never conclude "gone"
        st = j.get("status", {})
        if st.get("succeeded"):
            return "succeeded"
        if st.get("failed") or any(c.get("type") == "Failed" and c.get("status") == "True" for c in st.get("conditions", [])):
            return "failed"
        return "running"

    def stop(self, name):
        self._req("DELETE", f"/apis/batch/v1/namespaces/{NS}/jobs/{name}?propagationPolicy=Background")


class LocalLauncher:
    """Subprocess per task (tests and local smoke runs)."""

    def __init__(self, hub=None):
        self.procs = {}
        self.hub = hub

    def start(self, task):
        # Like a Job: the worker gets its own task token and none of the hub's secrets.
        env = {k: v for k, v in os.environ.items()
               if k not in ("WORKER_SECRET", "WATCHDOG_TOKEN", "DASHBOARD_TOKEN", "EXECUTOR_TOKEN", "GITHUB_TOKEN", "FORGEJO_TOKEN")
               and not k.startswith("SLACK_")}
        env.update(TASK_ID=str(task["id"]), HUB_URL=self.hub or HUB_URL, WORKER_MODEL=task["model"] or "sonnet",
                   WORKER_TOKEN=task_token(os.environ.get("WORKER_SECRET", ""), task["id"]))
        work = os.path.join(os.environ.get("LOCAL_WORK", "/tmp/agents-work"), str(task["id"]))
        os.makedirs(work, exist_ok=True)
        p = subprocess.Popen([sys.executable, "-m", "agents.worker"], env=env, cwd=work,
                             stdout=subprocess.DEVNULL, stderr=open(os.path.join(work, "worker.err"), "a"))
        name = job_name(task["id"])
        self.procs[name] = p
        return name

    def status(self, name):
        p = self.procs.get(name)
        if not p:
            return "gone"
        rc = p.poll()
        return "running" if rc is None else ("succeeded" if rc == 0 else "failed")

    def stop(self, name):
        p = self.procs.get(name)
        if p and p.poll() is None:
            p.terminate()


def reconcile(store, launcher):
    """Start queued tasks up to MAX_WORKERS; mark tasks whose worker ended without a final state."""
    running = store.rows("SELECT id, job FROM tasks WHERE status='running'")
    for t in running:
        st = launcher.status(t["job"]) if t["job"] else "gone"
        if st == "running":
            continue
        with store.tx():
            # Re-read: the worker may have checkpointed its final state between the SELECT above and status().
            cur = store.one("SELECT state, status FROM tasks WHERE id=?", (t["id"],))
            if not cur or cur["status"] != "running":
                continue
            if cur["state"] in ("ready", "failed", "dropped") or (st == "succeeded" and cur["state"] in FINISHED_STATES):
                store.save_task(t["id"], status="failed" if cur["state"] == "failed" else "done")
                continue
            store.save_task(t["id"], status="failed", state="failed", attention=f"worker ended ({st}) without a result")
            execq.cancel_for_task(store, t["id"])  # nobody is waiting for its Mac jobs any more
            store.log_step(t["id"], "hub", "worker-ended", st)
            store.post_event(f"task:{t['id']}", "hub", "report", f"task {t['id']} failed: worker ended ({st}) without a result")
    slots = MAX_WORKERS - len(store.rows("SELECT id FROM tasks WHERE status='running'"))
    now = time.time()
    for t in store.rows("SELECT * FROM tasks WHERE status='queued' ORDER BY id"):
        if slots <= 0:
            break
        if START_BACKOFF.get(t["id"], (0, 0))[1] > now:
            continue
        slots -= 1
        try:
            name = launcher.start(t)
        except Exception as err:  # noqa: BLE001 - report, back off, give up after START_ATTEMPTS
            n = START_BACKOFF.get(t["id"], (0, 0))[0] + 1
            START_BACKOFF[t["id"]] = (n, now + min(300, 5 * 2 ** (n - 1)))
            store.log_step(t["id"], "hub", f"start-failed ({n})", str(err)[:300])
            if n >= START_ATTEMPTS:
                START_BACKOFF.pop(t["id"], None)
                try:  # the Job may exist without its token Secret: do not leave its pod waiting for hours
                    launcher.stop(job_name(t["id"]))
                except Exception:  # noqa: BLE001
                    pass
                msg = f"worker could not be started: {str(err)[:200]}"
                store.save_task(t["id"], status="failed", state="failed", attention=msg)
                store.post_event(f"task:{t['id']}", "hub", "report", f"task {t['id']} failed: {msg}")
            continue
        START_BACKOFF.pop(t["id"], None)
        store.save_task(t["id"], status="running", job=name)
        store.x("INSERT INTO jobs(ts,task_id,name,status,started) VALUES(?,?,?,?,?)",
                (time.time(), t["id"], name, "running", time.time()))
        store.log_step(t["id"], "hub", "start", name)
