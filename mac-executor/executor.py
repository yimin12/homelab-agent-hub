#!/usr/bin/env python3
"""homelab-agents Mac executor (D9: the hub stores, the Mac computes). Runs as the user under launchd.

Outbound only: it long-polls the hub at https://agents.dev.example.com/api/executor/* (internal gateway,
LAN/VPN), claims one job at a time by lease, heartbeats it while it runs, and posts the result. Results
are written to disk first and re-posted until the hub acknowledges them, so a crash, a sleep or a hub
restart never loses one (the hub de-duplicates by job id). Only named capabilities run (caps.py); the
parameters are validated again here with the hub's own rules (agents/capabilities.py).

Token: macOS Keychain, service homelab-agents-executor, account executor
(homelab scripts/setup_agents_executor_keychain.py puts it there from Vault). Standard library only."""
import json
import os
import ssl
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))  # the repo root: agents.capabilities, agents.safety
sys.path.insert(0, HERE)

from agents import capabilities  # noqa: E402
import caps  # noqa: E402

VERSION = "1"
HUB = os.environ.get("AGENTS_HUB", "https://agents.dev.example.com")
NAME = os.environ.get("EXECUTOR_NAME", "mac")
STATE = os.environ.get("EXECUTOR_STATE", os.path.expanduser("~/Library/Application Support/homelab-agents-executor"))
KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT = "homelab-agents-executor", "executor"
BEAT = 30


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def keychain_token():
    if os.environ.get("EXECUTOR_TOKEN"):  # tests and local runs
        return os.environ["EXECUTOR_TOKEN"]
    r = subprocess.run(["security", "find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", KEYCHAIN_ACCOUNT, "-w"],
                       capture_output=True, text=True)
    if r.returncode:
        sys.exit("executor token not in the Keychain (run setup_agents_executor_keychain.py)")
    return r.stdout.strip()


class Hub:
    def __init__(self, url, token, opener=None):
        self.url, self.token = url.rstrip("/"), token
        self.ctx = ssl.create_default_context()
        self.opener = opener

    def post(self, path, body, timeout=40):
        req = urllib.request.Request(f"{self.url}/api/executor/{path}", data=json.dumps(body).encode(), method="POST",
                                     headers={"X-Executor-Token": self.token, "Content-Type": "application/json"})
        if self.opener:
            return self.opener(req, timeout)
        with urllib.request.urlopen(req, timeout=timeout, context=self.ctx if self.url.startswith("https") else None) as r:
            return json.load(r)


class Executor:
    def __init__(self, hub, state=STATE, name=NAME, caps_=None):
        self.hub, self.state, self.name = hub, state, name
        self.caps = caps_ or caps.CAPS
        os.makedirs(os.path.join(state, "pending"), exist_ok=True)

    # results survive restarts until the hub has them
    def _pending(self):
        d = os.path.join(self.state, "pending")
        return [os.path.join(d, f) for f in sorted(os.listdir(d)) if f.endswith(".json")]

    def save_result(self, job, ok, result=None, error=None, exit_status=None):
        body = {"lease": job["lease"], "ok": ok, "result": result or {}, "error": error, "exit_status": exit_status}
        path = os.path.join(self.state, "pending", f"{int(job['id']):08d}.json")
        with open(path + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"id": job["id"], "body": body}, f, ensure_ascii=False)
        os.replace(path + ".tmp", path)
        return path

    def flush(self):
        """Post every saved result; keep the ones the hub has not acknowledged."""
        for path in self._pending():
            item = json.load(open(path, encoding="utf-8"))
            try:
                self.hub.post(f"jobs/{int(item['id'])}/result", item["body"])
            except urllib.error.HTTPError as err:
                if err.code not in (404, 409):  # gone, or leased to another claim: nothing more to do
                    log(f"result {item['id']}: HTTP {err.code}, will retry")
                    continue
                log(f"result {item['id']}: dropped (HTTP {err.code})")
            except (urllib.error.URLError, OSError, ValueError) as err:
                log(f"result {item['id']}: hub unreachable ({type(err).__name__}), will retry")
                return False
            os.unlink(path)
        return True

    def run_job(self, job):
        ctx = caps.Ctx(job["id"], log=log)
        out = {}

        def work():
            try:
                params = capabilities.validate(job["capability"], job["params"])
                fn = self.caps.get(job["capability"])
                if not fn:
                    raise caps.CapError(f"this executor cannot run {job['capability']}")
                out["result"] = fn(params, ctx)
                out["ok"] = True
            except (caps.CapError, capabilities.ParamError) as err:
                out["error"] = str(err)
            except Exception as err:  # noqa: BLE001 - reported to the hub, the daemon keeps going
                traceback.print_exc()
                out["error"] = f"{type(err).__name__}: {err}"[:1000]

        log(f"job {job['id']}: {job['capability']} (attempt {job.get('attempt')})")
        th = threading.Thread(target=work, daemon=True)
        th.start()
        while th.is_alive():
            th.join(BEAT)
            if th.is_alive():
                try:
                    hb = self.hub.post(f"jobs/{int(job['id'])}/heartbeat", {"lease": job["lease"]})
                    self.hub.post("heartbeat", {"name": self.name, "capabilities": sorted(self.caps), "version": VERSION})
                    if hb.get("cancel"):
                        log(f"job {job['id']}: cancelled by the hub")
                        ctx.cancelled = True
                except urllib.error.HTTPError as err:
                    if err.code == 409:
                        ctx.cancelled = True  # the lease went to another claim
                except (urllib.error.URLError, OSError, ValueError):
                    pass  # keep working; the lease may run out and the result is then a late duplicate
        ok = out.get("ok", False)
        log(f"job {job['id']}: {'done' if ok else 'failed: ' + str(out.get('error'))[:200]}")
        self.save_result(job, ok, out.get("result"), out.get("error"), 0 if ok else 1)
        self.flush()

    def once(self, wait=20):
        if not self.flush():
            return "offline"
        r = self.hub.post("claim", {"name": self.name, "capabilities": sorted(self.caps), "version": VERSION,
                                    "wait": wait}, timeout=wait + 20)
        job = r.get("job")
        if not job:
            return "idle"
        self.run_job(job)
        return "ran"

    def forever(self):
        log(f"executor {self.name} -> {self.hub.url} ({', '.join(sorted(self.caps))})")
        backoff = 5
        while True:
            try:
                state = self.once()
                backoff = 5
                if state == "offline":
                    time.sleep(30)
            except (urllib.error.URLError, OSError, ValueError) as err:
                log(f"hub unreachable ({type(err).__name__}: {str(err)[:120]}); retry in {backoff}s")
                time.sleep(backoff)
                backoff = min(300, backoff * 2)
            except Exception:  # noqa: BLE001
                traceback.print_exc()
                time.sleep(30)


def main():
    if "--check" in sys.argv:  # setup check: token present, hub reachable
        hub = Hub(HUB, keychain_token())
        print(json.dumps(hub.post("heartbeat", {"name": NAME, "capabilities": sorted(caps.CAPS), "version": VERSION})))
        return 0
    Executor(Hub(HUB, keychain_token())).forever()


if __name__ == "__main__":
    sys.exit(main())
