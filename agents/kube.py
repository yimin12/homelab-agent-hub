"""A small Kubernetes API client (standard library only): the in-cluster ServiceAccount token and CA, JSON
in and out. Used by the doctor (agents/doctor.py) and by the hub to start an immediate doctor run.

Every write goes through `write()`, which counts it in `self.writes`: the doctor's report mode asserts that
count stays zero, and the tests read it to see exactly which write calls were made."""
import json
import os
import ssl
import urllib.error
import urllib.parse
import urllib.request

SA = "/var/run/secrets/kubernetes.io/serviceaccount"


class KubeError(RuntimeError):
    def __init__(self, code, msg=""):
        super().__init__(f"HTTP {code}: {msg}"[:300])
        self.code, self.message = code, msg or ""


class Client:
    def __init__(self, base=None, token=None, ctx=None, timeout=20):
        if base is None:
            base = f"https://{os.environ.get('KUBERNETES_SERVICE_HOST', 'kubernetes.default.svc')}:" \
                   f"{os.environ.get('KUBERNETES_SERVICE_PORT', '443')}"
            if ctx is None and os.path.exists(f"{SA}/ca.crt"):
                ctx = ssl.create_default_context(cafile=f"{SA}/ca.crt")
        self.base, self._token, self.ctx, self.timeout = base.rstrip("/"), token, ctx, timeout
        self.writes = []  # (method, path) of every write call made

    def token(self):
        if self._token is not None:
            return self._token
        with open(f"{SA}/token") as f:  # re-read every call: projected tokens rotate
            return f.read().strip()

    def _call(self, method, path, body=None, ctype="application/json", raw=False):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, method=method, data=data,
                                     headers={"Authorization": "Bearer " + self.token(), "Content-Type": ctype,
                                              "Accept": "text/plain" if raw else "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self.ctx) as r:
                out = r.read()
                return out.decode("utf-8", "replace") if raw else (json.loads(out) if out else {})
        except urllib.error.HTTPError as e:
            try:
                msg = json.loads(e.read() or b"{}").get("message", "")
            except (ValueError, AttributeError):
                msg = ""
            finally:
                e.close()
            raise KubeError(e.code, msg) from None
        except (urllib.error.URLError, OSError, ValueError) as e:
            raise KubeError(599, f"{type(e).__name__}: {e}") from None

    def get(self, path, **query):
        q = {k: v for k, v in query.items() if v is not None}
        return self._call("GET", path + ("?" + urllib.parse.urlencode(q) if q else ""))

    def items(self, path, **query):
        return self.get(path, **query).get("items") or []

    def log(self, ns, pod, container=None, previous=False, tail=80):
        q = {"tailLines": str(tail)}
        if container:
            q["container"] = container
        if previous:
            q["previous"] = "true"
        return self._call("GET", f"/api/v1/namespaces/{ns}/pods/{pod}/log?" + urllib.parse.urlencode(q), raw=True)

    def dry_run(self, method, path, body):
        """A server-side dry run (?dryRun=All): admission runs, nothing is stored. Not counted as a write."""
        return self._call(method, path + "?dryRun=All", body)

    def write(self, method, path, body=None, ctype="application/json"):
        self.writes.append((method, path.split("?")[0]))
        return self._call(method, path, body, ctype)


def name_of(obj):
    return (obj.get("metadata") or {}).get("name", "")


def ns_of(obj):
    return (obj.get("metadata") or {}).get("namespace", "")
