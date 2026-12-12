"""Doctor phase 2: the hosts check (Prometheus is a fake), the Lima proposal and its Ready re-check, the host
actions (allowlists in the playbook and the hub, the ssh argv, exit codes, timeouts, the check task and report
mode refusing them, a missing key), the hourly access probe, and the watchdog's stale-doctor report. No ssh,
host or cluster is ever contacted: ssh is a fake runner, the Kubernetes API a fake server on localhost."""
import http.server
import json
import os
import socket
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

import test_doctor as T  # noqa: E402 - the doctor tests' fixtures (env, fake API, fake hub)
from agents import doctor, doctor_checks as checks, doctor_hosts as hosts, doctor_hub, doctor_playbook as pb, hub, launcher, watchdog  # noqa: E402
from agents.store import Store  # noqa: E402

NOW = T.NOW
GUEST = {"host": "pve01", "vmid": 120, "kind": "qemu", "name": "media01", "needs": ["truenas"]}
CFG = {**T.CFG,
       "hosts": {"pve01": {"ip": "192.168.10.20", "user": "doctor"}, "pve02": {"ip": "192.168.10.21", "user": "doctor"},
                 "macmini": {"ip": "192.168.10.23", "user": "user"}},
       "host_guests": {"192.168.10.60": GUEST,
                       "192.168.10.58": {"host": "pve02", "vmid": 110, "kind": "qemu", "name": "truenas"}},
       "lima_nodes": {"k8s03macmini": {"host": "macmini", "instance": "k8s03macmini"}},
       "host_services": {"pve02": ["homelab-heartbeat.service"]},
       "host_fs_jobs": "pve-hosts|host-node|host-node-auth", "prometheus_url": "http://prom.test"}

START = {"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "120"}}
LIMA = {"type": "lima_restart", "args": {"host": "macmini", "instance": "k8s03macmini"}}
SVC = {"type": "host_service_restart", "args": {"host": "pve02", "unit": "homelab-heartbeat.service"}}


def series(metric, value):
    return {"metric": metric, "value": [NOW, str(value)]}


def fs(inst, mp, used, job="host-node", fstype="ext4", ro=0, host=None, device="/dev/sda1"):
    m = {"job": job, "instance": inst, "mountpoint": mp, "fstype": fstype, "device": device, **({"host": host} if host else {})}
    return m, used, ro


class FakeProm:
    """Answers the hosts check's instant queries from a few tables."""

    def __init__(self, fss=(), down=(), heartbeat=None, pve02_up=True, fail=None, webhook_missing=0, post_failed=0, raw_fs=None):
        self.fss, self.down, self.heartbeat, self.pve02_up, self.fail = list(fss), list(down), heartbeat, pve02_up, fail
        self.flags = {"homelab_heartbeat_webhook_missing": webhook_missing, "homelab_heartbeat_post_failed": post_failed}
        self.raw_fs = raw_fs  # (size rows, avail rows) given as they are, e.g. NaN values
        self.queries = []

    def __call__(self, url, q, timeout=15):
        self.queries.append(q)
        if self.fail and self.fail in q:
            raise RuntimeError("Prometheus 查询失败：boom")
        for metric, v in self.flags.items():
            if q == f"{metric} == 1":
                return [series({"instance": "pve02", "job": "pve-hosts"}, 1)] if v else []
        if self.raw_fs and q.startswith("node_filesystem_size_bytes"):
            return self.raw_fs[0]
        if self.raw_fs and q.startswith("node_filesystem_avail_bytes"):
            return self.raw_fs[1]
        if self.raw_fs and q.startswith("node_filesystem_readonly"):
            return []
        if q.startswith("node_filesystem_size_bytes"):
            return [series(m, 1000) for m, _, _ in self.fss]
        if q.startswith("node_filesystem_avail_bytes"):
            return [series(m, 1000 - used * 10) for m, used, _ in self.fss]
        if q.startswith("node_filesystem_readonly"):
            return [series(m, ro) for m, _, ro in self.fss]
        if q.startswith("max_over_time(up"):
            return [series(m, 0) for m in self.down]
        if q.startswith("time() - homelab_heartbeat"):
            return [] if self.heartbeat is None else [series({"instance": "pve02", "job": "pve-hosts"}, self.heartbeat)]
        if q.startswith('up{job="pve-hosts",instance="pve02"}'):
            return [series({"instance": "pve02", "job": "pve-hosts"}, 1 if self.pve02_up else 0)]
        raise AssertionError(q)


class PromPatch(unittest.TestCase):
    def setUp(self):
        self._q = checks.prom_query
        self.addCleanup(setattr, checks, "prom_query", self._q)

    def prom(self, **kw):
        p = FakeProm(**kw)
        checks.prom_query = p
        return p

    def ctx(self, cfg=CFG, access=None, first=None, api=None):
        c = checks.Ctx(api.client if api else None, NOW, {}, cfg)
        c.host_access, c.host_probe_first = access or {}, first
        return c


# --- the hosts check -----------------------------------------------------------------------------------------

OK_ACCESS = {h: {"ts": NOW - 600, "ok": True, "error": ""} for h in CFG["hosts"]}


class HostsCheck(PromPatch):
    def run_check(self, **kw):
        return checks.check_hosts(self.ctx(access=OK_ACCESS, **kw))

    def test_filesystem_thresholds(self):
        self.prom(fss=[fs("192.168.10.63:9100", "/", 89, host="orca01"), fs("192.168.10.63:9100", "/data", 90, host="orca01"),
                       fs("pve01", "/", 96, job="pve-hosts")], heartbeat=60)
        out = self.run_check()
        got = sorted((f["target"]["name"], f["severity"]) for f in out)
        self.assertEqual(got, [("orca01:/data", "warning"), ("pve01:/", "critical")])
        f = [f for f in out if f["target"]["name"] == "pve01:/"][0]
        self.assertEqual((f["check"], f["fix"], f["evidence"]["used_percent"]), ("hosts", [], 96.0))
        self.assertTrue(f["manual"])  # manual steps only, never an action

    def test_skipped_filesystems_readonly_and_one_per_mountpoint(self):
        self.prom(fss=[fs("pve01", "/run", 99, job="pve-hosts", fstype="tmpfs"),
                       fs("pve01", "/var/lib/docker/x", 99, job="pve-hosts", fstype="overlay"),
                       fs("pve01", "/snap/a", 99, job="pve-hosts", fstype="squashfs"),
                       fs("pve01", "/mnt/s", 99, job="pve-hosts", fstype="fuse.sshfs"),
                       fs("pve01", "/dev", 99, job="pve-hosts", fstype="devtmpfs"),
                       fs("pve01", "/iso", 99, job="pve-hosts", ro=1),
                       fs("pve01", "/", 92, job="pve-hosts", device="/dev/a"), fs("pve01", "/", 93, job="pve-hosts", device="/dev/b")],
                  heartbeat=60)
        out = self.run_check()
        self.assertEqual([f["target"]["name"] for f in out], ["pve01:/"])

    def test_roaming_jobs_never_produce_findings(self):
        self.prom(fss=[fs("192.168.10.20:9101", "/", 99, job="host-node-auth-roaming", host="mbp")],
                  down=[{"job": "host-node-auth-roaming", "instance": "192.168.10.20:9101", "host": "mbp"},
                        {"job": "host-process-roaming", "instance": "192.168.10.61:9256"}], heartbeat=60)
        self.assertEqual(self.run_check(), [])
        # even when the configured regex would match them
        self.assertEqual(checks.check_hosts(self.ctx(cfg={**CFG, "host_fs_jobs": "host-.*"}, access=OK_ACCESS)), [])

    def test_target_down_proposes_starting_the_guest(self):
        self.prom(down=[{"job": "host-node", "instance": "192.168.10.60:9100", "host": "media01"},
                        {"job": "host-node", "instance": "192.168.10.64:9100", "host": "orca02"}], heartbeat=60)
        out = {f["target"]["name"]: f for f in self.run_check()}
        self.assertEqual(out["media01"]["fix"], [START])
        self.assertEqual(out["media01"]["severity"], "critical")
        self.assertNotIn("依赖", out["media01"]["summary"])  # truenas is up
        self.assertEqual(out["orca02"]["fix"], [])  # not in host_guests: manual only
        # the proposal is tier 2 (approval), never tier 1
        self.assertEqual(pb.Playbook(None, CFG, {}, "fix", NOW).classify(pb.normalize(START))[0], "tier2")

    def test_target_down_says_when_a_dependency_is_down_too(self):
        self.prom(down=[{"job": "host-node", "instance": "192.168.10.60:9100", "host": "media01"},
                        {"job": "host-node-auth", "instance": "192.168.10.58:9100", "host": "truenas"}], heartbeat=60)
        out = {f["target"]["name"]: f for f in self.run_check()}
        self.assertIn("truenas", out["media01"]["summary"])
        self.assertIn("依赖", out["media01"]["summary"])
        self.assertTrue(any("truenas" in m for m in out["media01"]["manual"]))
        self.assertEqual(out["truenas"]["fix"], [{"type": "pve_guest_start", "args": {"host": "pve02", "vmid": "110"}}])

    def test_heartbeat_stale_missing_and_fresh(self):
        self.prom(heartbeat=60)
        self.assertEqual(self.run_check(), [])
        self.prom(heartbeat=1500)
        out = self.run_check()
        self.assertEqual([(f["target"]["kind"], f["severity"]) for f in out], [("Heartbeat", "warning")])
        self.assertIn("外部心跳停了", out[0]["summary"])
        self.prom(heartbeat=None, pve02_up=True)
        out2 = self.run_check()
        self.assertEqual([f["target"]["kind"] for f in out2], ["Heartbeat"])
        self.assertEqual(out2[0]["fp"], out[0]["fp"])  # one incident whichever way it stopped
        self.prom(heartbeat=None, pve02_up=False)  # pve02 itself is off: its target-down says so, not this
        self.assertEqual(self.run_check(), [])
        self.prom(heartbeat=None, pve02_up=True)
        self.assertEqual(checks.check_hosts(self.ctx(cfg={**CFG, "heartbeat_check": False}, access=OK_ACCESS)), [])  # rolled back

    def test_host_access_stale_failed_and_never(self):
        self.prom(heartbeat=60)
        acc = {"pve01": {"ts": NOW - 4 * 3600, "ok": True, "error": ""},
               "pve02": {"ts": NOW - 600, "ok": False, "error": "退出码 255：Permission denied (publickey)"},
               "macmini": {"ts": NOW - 600, "ok": True, "error": ""}}
        out = {f["target"]["name"]: f for f in checks.check_hosts(self.ctx(access=acc))}
        self.assertEqual(sorted(out), ["pve01", "pve02"])
        self.assertIn("4 小时前", out["pve01"]["summary"])
        self.assertIn("publickey", out["pve02"]["summary"])
        self.assertEqual({f["severity"] for f in out.values()}, {"warning"})
        # no result yet: quiet until the first probe is older than 3 h
        self.assertEqual(checks.check_hosts(self.ctx(access={}, first=NOW - 600)), [])
        never = checks.check_hosts(self.ctx(access={}, first=NOW - 4 * 3600))
        self.assertEqual(sorted(f["target"]["name"] for f in never), ["macmini", "pve01", "pve02"])

    def test_a_failed_query_makes_the_check_an_error(self):
        self.prom(fail="max_over_time")
        found, status = checks.run_all(self.ctx(access=OK_ACCESS), [("hosts", checks.check_hosts)])
        self.assertIn("boom", status["hosts"])
        self.assertEqual([(f["check"], f["target"]["name"]) for f in found], [("check_error", "hosts")])

    def test_prometheus_error_answer_and_bad_job_regex(self):
        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                b = json.dumps({"status": "error", "error": "parse error"}).encode()
                self.send_response(400 if "bad" in self.path else 200)
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        url = f"http://127.0.0.1:{srv.server_port}"
        with self.assertRaises(RuntimeError):
            self._q(url, "up")
        with self.assertRaises(urllib.error.HTTPError):
            self._q(url, "bad")
        self.prom(heartbeat=60)
        with self.assertRaises(ValueError):  # it goes into PromQL: only plain job names
            checks.check_hosts(self.ctx(cfg={**CFG, "host_fs_jobs": 'x"} or vector(1) #'}))

    def test_no_prometheus_url_still_checks_host_access(self):
        p = self.prom()
        out = checks.check_hosts(self.ctx(cfg={**CFG, "prometheus_url": ""}, access={}, first=NOW - 5 * 3600))
        self.assertEqual(len(out), 3)
        self.assertEqual(p.queries, [])

    def test_target_down_alert_is_covered_by_the_hosts_check(self):
        c = self.ctx()
        c.check_status["hosts"] = "ok"
        self.assertTrue(checks._covered_by_check(c, "TargetDown", {"job": "pve-hosts"}))
        self.assertTrue(checks._covered_by_check(c, "TargetDown", {"job": "host-node-auth"}))
        self.assertTrue(checks._covered_by_check(c, "TargetDown", {"job": "host-process"}))  # every host-* job now
        self.assertTrue(checks._covered_by_check(c, "TargetDown", {"job": "host-gpu"}))
        self.assertFalse(checks._covered_by_check(c, "TargetDown", {"job": "kubelet"}))
        self.assertFalse(checks._covered_by_check(c, "TargetDown", {"job": "host-node-auth-roaming"}))
        self.assertFalse(checks._covered_by_check(c, "TargetDown", {"job": "host-process-roaming"}))


# --- Lima ----------------------------------------------------------------------------------------------------

def lima_node(ready, since):
    n = T.node("k8s03macmini", ready=ready)
    n["status"]["conditions"][0]["lastTransitionTime"] = T.iso(since)
    return n


class LimaProposal(T.Base):
    def test_notready_10_minutes_proposes_lima_restart(self):
        self.o["nodes"] = [lima_node(False, NOW - 900), T.node("k8s01", ready=False)]
        out = {f["target"]["name"]: f for f in checks.check_nodes(T.ctx(self.api, cfg=CFG))}
        self.assertEqual(out["k8s03macmini"]["fix"], [LIMA])
        self.assertEqual(out["k8s01"]["fix"], [])  # not a Lima node
        self.o["nodes"] = [lima_node(False, NOW - 300)]
        self.assertEqual(checks.check_nodes(T.ctx(self.api, cfg=CFG))[0]["fix"], [])  # not 10 minutes yet

    def test_whole_check_run_only_asks(self):
        self.o["nodes"] = [lima_node(False, NOW - 900)]
        h = T.FakeHub()
        calls = []
        s, findings, actions = doctor.run(self.api.client, h, mode="fix", cfg=CFG, now=NOW, llm=lambda *a, **k: {"ok": False, "text": "", "err": "off"},
                                          checks_list=[("nodes", checks.check_nodes)], image="img")
        plan = findings[0]["plan"]
        self.assertEqual((plan["status"], plan["proposals"], plan["done"]), ("awaiting_approval", [LIMA], []))
        self.assertEqual((self.api.writes, calls, actions), ([], [], []))


# --- host actions --------------------------------------------------------------------------------------------

class FakeSSH:
    def __init__(self, code=0, out=b"started\n", err=b"", timeout=False):
        self.code, self.out, self.err, self.timeout, self.calls = code, out, err, timeout, []

    def __call__(self, argv, **kw):
        self.calls.append((argv, kw))
        if self.timeout:
            raise subprocess.TimeoutExpired(argv, kw.get("timeout"), output=b"partial", stderr=b"")
        return subprocess.CompletedProcess(argv, self.code, self.out, self.err)


class KeyDir(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        for f in ("id_ed25519", "known_hosts"):
            with open(os.path.join(self.dir, f), "w") as fh:
                fh.write("fake\n")
        self._kd = hosts.KEY_DIR
        hosts.KEY_DIR = self.dir
        self.addCleanup(setattr, hosts, "KEY_DIR", self._kd)

    def play(self, task="approvals", mode="fix", kube=None, ssh=None, cfg=CFG):
        p = pb.Playbook(kube, cfg, {}, mode, NOW)
        p.task, p.ssh = task, ssh
        return p


class Validation(KeyDir):
    def test_allowlists_in_the_playbook(self):
        p = self.play()
        for a in (START, LIMA, SVC):
            self.assertEqual(p.classify(pb.normalize(a))[0], "tier2", a)
        bad = [{"type": "pve_guest_start", "args": {"host": "pve02", "vmid": "120"}},   # right vmid, wrong host
               {"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "121"}},   # unlisted vmid
               {"type": "pve_guest_start", "args": {"host": "pve09", "vmid": "120"}},   # unknown host
               {"type": "lima_restart", "args": {"host": "macmini", "instance": "default"}},
               {"type": "lima_restart", "args": {"host": "pve01", "instance": "k8s03macmini"}},
               {"type": "host_service_restart", "args": {"host": "pve02", "unit": "sshd.service"}},
               {"type": "host_service_restart", "args": {"host": "pve01", "unit": "homelab-heartbeat.service"}}]
        ssh = FakeSSH()
        p.ssh = ssh
        for a in bad:
            n = pb.normalize(a)
            self.assertIsNotNone(n, a)
            self.assertEqual(p.classify(n)[0], "never", a)
            self.assertFalse(p.run(n, approved=True)["ok"], a)
        self.assertEqual(ssh.calls, [])

    def test_normalize_rejects_malformed_arguments(self):
        for args in ({"host": "pve01", "vmid": "120;reboot"}, {"host": "pve01", "vmid": "$(id)"}, {"host": "pve01", "vmid": "-1"},
                     {"host": "PVE01", "vmid": "120"}, {"host": "pve01", "vmid": 120}, {"host": "pve01", "vmid": "120 121"},
                     {"host": "pve01"}, {"host": "pve01", "vmid": "120", "x": "1"}):
            self.assertIsNone(pb.normalize({"type": "pve_guest_start", "args": args}), args)
        self.assertIsNone(pb.normalize({"type": "host_service_restart", "args": {"host": "pve02", "unit": "-f"}}))
        self.assertIsNone(pb.normalize({"type": "lima_restart", "args": {"host": "macmini", "instance": "a\nb"}}))
        with self.assertRaises(ValueError):  # the argv is never built for something off the list
            hosts.action_argv({"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "999"}}, CFG)

    def test_the_model_cannot_propose_host_actions(self):
        from agents import doctor_diag as diag
        f = {"target": {"ns": "", "kind": "Host", "name": "media01"}, "fp": "x", "check": "hosts", "evidence": {},
             "summary": "主机 media01 10 分钟没有被抓到", "severity": "critical"}
        out = diag.validate({"diagnosis": "d", "confidence": 0.5, "actions": [START], "manual_steps": []}, f)
        self.assertEqual(out["actions"], [])
        self.assertNotIn("pve_guest_start", diag.prompt(f, {}, []))


class Execution(KeyDir):
    def test_argv_without_a_shell(self):
        ssh = FakeSSH(out=b"running\n")
        res = self.play(ssh=ssh).run(pb.normalize(START), approved=True)
        self.assertTrue(res["ok"], res)
        argv, kw = ssh.calls[0]
        self.assertEqual(argv, ["ssh", "-i", f"{self.dir}/id_ed25519", "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes",
                                "-o", "ConnectTimeout=10", "-o", "StrictHostKeyChecking=yes",
                                "-o", f"UserKnownHostsFile={self.dir}/known_hosts", "-o", "HostKeyAlgorithms=ssh-ed25519",
                                "doctor@192.168.10.20", "pve-guest-start", "120"])
        self.assertIsInstance(argv, list)
        self.assertEqual((kw["shell"], kw["timeout"], kw["stdin"]), (False, 120, subprocess.DEVNULL))
        self.assertNotIn("PYTHONPATH", kw["env"])
        self.assertEqual(res["keys"], ["pve01/Guest/120"])
        svc = FakeSSH(out=b"active\n")
        self.play(ssh=svc).run(pb.normalize(SVC), approved=True)
        self.assertEqual(svc.calls[0][0][-3:], ["doctor@192.168.10.21", "service-restart", "homelab-heartbeat.service"])

    def test_exit_codes(self):
        cases = [(0, b"running\n", dict(ok=True)), (3, b"guest is locked (backup)\n", dict(ok=False, forbidden=True)),
                 (2, b"", dict(ok=False, forbidden=True)), (1, b"qm: error\n", dict(ok=False)), (255, b"", dict(ok=False))]
        for code, out, want in cases:
            res = self.play(ssh=FakeSSH(code=code, out=out)).run(pb.normalize(START), approved=True)
            for k, v in want.items():
                self.assertEqual(bool(res.get(k)), v, (code, k, res))
            self.assertFalse(res.get("unknown"))
        self.assertIn("前提不满足", self.play(ssh=FakeSSH(code=3, out=b"locked\n")).run(pb.normalize(START), approved=True)["result"])
        res = self.play(ssh=FakeSSH(timeout=True)).run(pb.normalize(START), approved=True)
        self.assertEqual((res["ok"], res.get("unknown")), (False, True))
        self.assertIn("未知", res["result"])

    def test_output_is_tailed_and_scrubbed(self):
        big = (b"x" * 9000) + b"\npassword=hunter2\n"
        res = self.play(ssh=FakeSSH(out=big, err=b"token: abcdef0123456789abcdef0123456789\n")).run(pb.normalize(START), approved=True)
        self.assertNotIn("hunter2", res["log"])
        self.assertNotIn("abcdef0123456789abcdef0123456789", res["log"])
        self.assertLess(len(res["log"]), 2 * hosts.OUT_TAIL + 300)

    def test_check_task_and_report_mode_never_run_host_actions(self):
        ssh = FakeSSH()
        for p in (self.play(task="check", ssh=ssh), self.play(mode="report", ssh=ssh)):
            for a in (START, LIMA, SVC):
                res = p.run(pb.normalize(a), approved=True)
                self.assertFalse(res["ok"])
                self.assertTrue(res.get("skipped"))
        res = self.play(ssh=ssh).run(pb.normalize(START))  # not approved
        self.assertTrue(res.get("skipped"))
        self.assertEqual(ssh.calls, [])

    def test_missing_key_fails_the_action_and_nothing_else(self):
        hosts.KEY_DIR = os.path.join(self.dir, "absent")
        ssh = FakeSSH()
        res = self.play(ssh=ssh).run(pb.normalize(START), approved=True)
        self.assertEqual((res["ok"], res["result"]), (False, "host actions are not installed"))
        self.assertEqual(ssh.calls, [])
        self.assertEqual({h: r["error"] for h, r in hosts.probe(CFG, runner=ssh).items()},
                         {h: "host actions are not installed" for h in CFG["hosts"]})

    def test_one_host_action_per_host_per_run(self):
        ssh = FakeSSH()
        p = self.play(ssh=ssh)
        cfg2 = {**CFG, "host_guests": {**CFG["host_guests"], "192.168.10.61": {"host": "pve01", "vmid": 130, "kind": "lxc"}}}
        p.cfg = cfg2
        self.assertTrue(p.run(pb.normalize(START), approved=True)["ok"])
        second = p.run(pb.normalize({"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "130"}}), approved=True)
        self.assertTrue(second.get("skipped"))
        self.assertTrue(p.run(pb.normalize(SVC), approved=True)["ok"])  # another host
        self.assertEqual(len(ssh.calls), 2)


class LimaRecheck(T.Base, KeyDir):
    def setUp(self):
        T.Base.setUp(self)
        KeyDir.setUp(self)

    def test_ready_again_does_nothing(self):
        self.o["nodes"] = [lima_node(True, NOW - 60)]
        ssh = FakeSSH()
        res = self.play(kube=self.api.client, ssh=ssh).run(pb.normalize(LIMA), approved=True)
        self.assertEqual((res["ok"], res["result"]), (False, "节点已恢复，未执行"))
        self.assertEqual(ssh.calls, [])

    def test_still_notready_starts_the_restart(self):
        self.o["nodes"] = [lima_node(False, NOW - 900)]
        ssh = FakeSSH(out=b"started\n")
        res = self.play(kube=self.api.client, ssh=ssh).run(pb.normalize(LIMA), approved=True)
        self.assertTrue(res["ok"], res)
        self.assertIn("已开始，下一轮巡检确认节点是否恢复", res["result"])
        self.assertEqual(ssh.calls[0][0][-3:], ["user@192.168.10.23", "lima-restart", "k8s03macmini"])
        self.assertEqual(self.api.writes, [])


# --- approvals task and the hub --------------------------------------------------------------------------------

class ProbeHub(T.FakeHub):
    def __init__(self, probe=False, **kw):
        super().__init__(**kw)
        self.probe, self.access = probe, []

    def __call__(self, method, path, body=None):
        if path == "/api/internal/doctor/state?task=approvals":
            out, self.approved = self.approved, []
            return {"approved": out, **({"probe_hosts": True} if self.probe else {})}
        if path == "/api/internal/doctor/host-access":
            self.access.append(body)
            return {"ok": True}
        return super().__call__(method, path, body)


class ApprovalsTask(T.Base, KeyDir):
    def setUp(self):
        T.Base.setUp(self)
        KeyDir.setUp(self)

    def test_approved_host_action_reports_result_unknown_and_log(self):
        h = ProbeHub(approved=[{"id": 7, "fp": "f", "action": START}])
        s, out = doctor.run_approvals(self.api.client, h, mode="fix", cfg=CFG, now=NOW, image="img", ssh=FakeSSH(timeout=True))
        self.assertEqual((h.done[7]["ok"], h.done[7].get("unknown")), (False, True))
        self.assertIn("partial", h.done[7]["log"])
        self.assertEqual(h.access, [])  # no probe asked for

    def test_hourly_probe_when_the_hub_says_so(self):
        ssh = FakeSSH(out=b"ok\n")
        h = ProbeHub(probe=True)
        s, _ = doctor.run_approvals(self.api.client, h, mode="fix", cfg=CFG, now=NOW, image="img", ssh=ssh)
        self.assertEqual(h.access, [{"results": {n: {"ok": True, "error": ""} for n in CFG["hosts"]}}])
        self.assertEqual(sorted(c[0][-2:][1] for c in ssh.calls), ["ping"] * 3)
        self.assertEqual(sorted(c[0][-2] for c in ssh.calls), ["doctor@192.168.10.20", "doctor@192.168.10.21", "user@192.168.10.23"])
        bad = FakeSSH(code=255, out=b"", err=b"Permission denied (publickey).\n")
        h2 = ProbeHub(probe=True)
        doctor.run_approvals(self.api.client, h2, mode="fix", cfg=CFG, now=NOW, image="img", ssh=bad)
        self.assertFalse(h2.access[0]["results"]["pve01"]["ok"])
        self.assertIn("publickey", h2.access[0]["results"]["pve01"]["error"])


class HubHosts(unittest.TestCase):
    def setUp(self):
        self.store = Store(os.path.join(tempfile.mkdtemp(), "d.db"))
        self.slack = T.FakeSlack()
        self.d = doctor_hub.Doctor(self.store, self.slack, {"UOWNER"}, "C1", log=lambda *a: None, cfg=json.loads(json.dumps(CFG)))

    def report(self, proposals, now=NOW, fp="fp-h"):
        self.d.state_for_doctor(now)
        f = T.F(fp, status="awaiting_approval", proposals=proposals)
        f["check"] = "hosts"
        self.d.report({"run": {"started": now, "mode": "fix", "checks": {"hosts": "ok"}}, "findings": [f], "actions": []}, now)

    def approvals(self):
        return self.store.rows("SELECT * FROM doctor_approvals ORDER BY id")

    def test_hub_refuses_to_ask_about_unlisted_host_actions(self):
        self.report([START, {"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "121"}},
                     {"type": "host_service_restart", "args": {"host": "pve02", "unit": "sshd.service"}},
                     {"type": "lima_restart", "args": {"host": "pve02", "instance": "k8s03macmini"}}])
        self.assertEqual([json.loads(a["action"]) for a in self.approvals()], [START])

    def test_hub_refuses_to_approve_or_hand_out_when_the_allowlist_changed(self):
        self.report([START, SVC])
        a1, a2 = self.approvals()
        self.d.cfg["host_guests"] = {}
        code, body = self.d.decide(a1["id"], "approve", "alice", hash_=a1["hash"], now=NOW + 1)
        self.assertEqual(code, 409)
        self.assertIn("名单", body["error"])
        self.assertEqual(self.d.decide(a2["id"], "approve", "alice", hash_=a2["hash"], now=NOW + 1)[0], 200)
        self.d.cfg["host_services"] = {}  # changed again after the approval
        got = self.d.state_for_doctor(NOW + 2, task="approvals")
        self.assertEqual(got["approved"], [])
        self.assertEqual(self.store.one("SELECT status FROM doctor_approvals WHERE id=?", (a2["id"],))["status"], "failed")

    def test_one_host_action_per_host_per_handout(self):
        cfg = self.d.cfg
        cfg["host_guests"]["192.168.10.61"] = {"host": "pve01", "vmid": 130, "kind": "lxc"}
        b = {"type": "pve_guest_start", "args": {"host": "pve01", "vmid": "130"}}
        self.report([START, b, SVC])
        for a in self.approvals():
            self.d.decide(a["id"], "approve", "alice", hash_=a["hash"], now=NOW + 1)
        first = [x["action"] for x in self.d.state_for_doctor(NOW + 2, task="approvals")["approved"]]
        self.assertEqual(sorted(x["args"]["host"] for x in first), ["pve01", "pve02"])
        second = [x["action"] for x in self.d.state_for_doctor(NOW + 3, task="approvals")["approved"]]
        self.assertEqual(len(second), 1)
        self.assertEqual(second[0]["args"]["host"], "pve01")

    def test_hourly_probe_and_access_results(self):
        self.assertTrue(self.d.state_for_doctor(NOW, task="approvals").get("probe_hosts"))
        self.assertNotIn("probe_hosts", self.d.state_for_doctor(NOW + 300, task="approvals"))
        self.assertNotIn("probe_hosts", self.d.state_for_doctor(NOW + 3500, task="approvals"))
        self.assertTrue(self.d.state_for_doctor(NOW + 3601, task="approvals").get("probe_hosts"))
        self.d.host_access({"results": {"pve01": {"ok": True}, "pve02": {"ok": False, "error": "x" * 500}, "evil": {"ok": True}}}, NOW + 3602)
        st = self.d.state_for_doctor(NOW + 3603)
        self.assertEqual(sorted(st["host_access"]), ["pve01", "pve02"])
        self.assertEqual((st["host_access"]["pve01"]["ok"], len(st["host_access"]["pve02"]["error"])), (True, 200))
        self.assertEqual(st["host_probe_first"], NOW)
        # no hosts configured: never asked to probe
        d2 = doctor_hub.Doctor(Store(os.path.join(tempfile.mkdtemp(), "e.db")), None, None, "", log=lambda *a: None, cfg={})
        self.assertNotIn("probe_hosts", d2.state_for_doctor(NOW, task="approvals"))

    def test_done_unknown_counts_as_acted_and_keeps_the_log(self):
        self.report([START])
        a = self.approvals()[0]
        self.d.decide(a["id"], "approve", "alice", hash_=a["hash"], now=NOW + 1)
        self.d.state_for_doctor(NOW + 2, task="approvals")
        self.d.approval_done(a["id"], {"ok": False, "unknown": True, "result": "超时", "log": "partial"}, NOW + 3)
        self.assertEqual(self.store.one("SELECT status FROM doctor_approvals WHERE id=?", (a["id"],))["status"], "unknown")
        self.assertIn("pve01/Guest/120", self.store.cfg("doctor_state")["acted"])
        inc = self.store.one("SELECT * FROM doctor_incidents WHERE fp='fp-h'")
        self.assertEqual(json.loads(inc["logs"])[0]["log"], "partial")
        self.assertTrue(json.loads(inc["actions"])[-1]["unknown"])

    def test_refused_by_the_host_goes_to_a_person(self):
        self.report([START])
        a = self.approvals()[0]
        self.d.decide(a["id"], "approve", "alice", hash_=a["hash"], now=NOW + 1)
        self.d.state_for_doctor(NOW + 2, task="approvals")
        self.d.approval_done(a["id"], {"ok": False, "forbidden": True, "result": "主机拒绝执行（前提不满足）"}, NOW + 3)
        self.assertEqual(self.store.one("SELECT status FROM doctor_incidents WHERE fp='fp-h'")["status"], "needs_human")

    def test_last_check_only_from_runs_that_checked(self):
        self.d.report({"run": {"mode": "fix", "checks": {}, "error": "crash"}, "findings": []}, NOW)
        self.assertIsNone(self.store.cfg("doctor_last_check"))
        self.d.report({"run": {"mode": "fix", "checks": {"nodes": "ok"}}, "findings": []}, NOW + 10)
        self.assertEqual(self.store.cfg("doctor_last_check"), NOW + 10)


# --- HTTP routes and the watchdog --------------------------------------------------------------------------------

class HubHttpHosts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.prev = hub.HUB
        hub.DOCTOR_TOKEN = "doctor-secret"
        hub.DOCTOR_APPROVALS_TOKEN = "approvals-secret"
        cls.hub = hub.build(os.path.join(tempfile.mkdtemp(), "h.db"), launcher=launcher.LocalLauncher(),
                            llm=lambda *a, **k: {"text": "[]", "ok": True, "err": None, "latency": 0, "tokens": 0, "cost": 0})
        cls.hub.doctor.cfg = json.loads(json.dumps(CFG))
        with socket.socket() as sk:
            sk.bind(("127.0.0.1", 0))
            cls.port = sk.getsockname()[1]
        cls.srv = hub.Server(("127.0.0.1", cls.port), hub.Handler)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        hub.HUB = cls.prev

    req = T.HubHttp.req
    D = {"X-Doctor-Token": "doctor-secret"}
    AP = {"X-Doctor-Token": "approvals-secret"}
    W = {"X-Watchdog-Token": "watchdog-secret"}

    def test_host_access_route_needs_the_approvals_token(self):
        body = {"results": {"pve01": {"ok": True}}}
        self.assertEqual(self.req("POST", "/api/internal/doctor/host-access", body, self.W)[0], 401)
        self.assertEqual(self.req("POST", "/api/internal/doctor/host-access", body)[0], 401)
        self.assertEqual(self.req("POST", "/api/internal/doctor/host-access", body, self.D)[0], 401)  # the check task's: no
        self.assertEqual(self.req("POST", "/api/internal/doctor/host-access", body, self.AP)[0], 200)
        self.assertTrue(self.req("GET", "/api/internal/doctor/state", headers=self.D)[1]["host_access"]["pve01"]["ok"])

    def test_overview_and_one_doctor_escalation_per_episode(self):
        s = self.hub.store
        s.set_cfg("doctor_last_check", 123.0)
        self.assertEqual(self.req("GET", "/api/internal/overview", headers=self.D)[0], 401)
        code, ov = self.req("GET", "/api/internal/overview", headers=self.W)
        self.assertEqual((code, ov["doctor"]["last_check"]), (200, 123.0))
        n0 = s.one("SELECT COUNT(*) n FROM events WHERE kind='escalation' AND sender='watchdog'")["n"]
        for _ in range(3):
            self.assertEqual(self.req("POST", "/api/internal/escalations", {"doctor_stale": 123.0, "reason": "old"}, self.W)[0], 200)
        self.req("POST", "/api/internal/escalations", {"doctor_stale": 456.0, "reason": "old again"}, self.W)
        n = s.one("SELECT COUNT(*) n FROM events WHERE kind='escalation' AND sender='watchdog'")["n"]
        self.assertEqual(n - n0, 2)
        self.assertEqual(self.req("POST", "/api/internal/escalations", {"doctor_stale": 1, "reason": "x"}, self.D)[0], 401)


class WatchdogStaleDoctor(unittest.TestCase):
    def test_stale_doctor(self):
        now = NOW
        self.assertIsNone(watchdog.doctor_stale({"now": now, "tasks": []}))  # older hub: no field
        self.assertIsNone(watchdog.doctor_stale({"now": now, "doctor": {"last_check": now - 149 * 60}}))
        why = watchdog.doctor_stale({"now": now, "doctor": {"last_check": now - 151 * 60}})
        self.assertIn("151 分钟前", why)
        # right after a rollout: no last_check yet -> the hub's last report time, and with neither: unknown
        self.assertIsNone(watchdog.doctor_stale({"now": now, "doctor": {"last_check": None}}))
        self.assertIsNone(watchdog.doctor_stale({"now": now, "doctor": {"last_check": None, "last_run": now - 600}}))
        self.assertIn("151 分钟前", watchdog.doctor_stale({"now": now, "doctor": {"last_check": None, "last_run": now - 151 * 60}}))

    def test_main_escalates_before_judging_tasks(self):
        calls = []

        def fake(method, path, body=None):
            calls.append((method, path, body))
            return {"now": NOW, "tasks": [], "doctor": {"last_check": NOW - 4 * 3600}} if method == "GET" else {"ok": True}
        prev = watchdog.hub
        watchdog.hub = fake
        try:
            self.assertEqual(watchdog.main(), 0)
        finally:
            watchdog.hub = prev
        self.assertEqual(calls[1][:2], ("POST", "/api/internal/escalations"))
        self.assertEqual(calls[1][2]["doctor_stale"], NOW - 4 * 3600)


if __name__ == "__main__":
    unittest.main()
