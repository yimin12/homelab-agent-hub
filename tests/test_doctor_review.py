"""Doctor phase 2, review fixes (2026-12-12): the items of the two reviews, one test class each (item numbers as
in the review). Uses the fixtures of test_doctor and test_doctor_hosts; nothing real is contacted."""
import textwrap
import re
import json
import os
import shutil
import tempfile
import unittest

import test_doctor as T  # noqa: E402
import test_doctor_hosts as H  # noqa: E402
from agents import doctor, doctor_checks as checks, doctor_hosts as hosts, doctor_hub, doctor_playbook as pb  # noqa: E402
from agents.store import Store  # noqa: E402

NOW, CFG, START, LIMA = T.NOW, H.CFG, H.START, H.LIMA
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def hub_with(cfg=None, cfg_path=None, logs=None):
    store = Store(os.path.join(tempfile.mkdtemp(), "d.db"))
    log = (lambda *a: logs.append(" ".join(str(x) for x in a))) if logs is not None else (lambda *a: None)
    return store, doctor_hub.Doctor(store, T.FakeSlack(), {"UOWNER"}, "C1", log=log, cfg=cfg, cfg_path=cfg_path)


def ask_and_approve(store, d, action, now=NOW, fp="fp-r"):
    d.state_for_doctor(now)
    f = T.F(fp, status="awaiting_approval", proposals=[action])
    f["check"] = "hosts"
    d.report({"run": {"started": now, "mode": "fix", "checks": {"hosts": "ok"}}, "findings": [f], "actions": []}, now)
    a = store.rows("SELECT * FROM doctor_approvals ORDER BY id DESC")[0]
    assert d.decide(a["id"], "approve", "alice", hash_=a["hash"], now=now)[0] == 200
    return a


# --- 8: approved host actions age out ------------------------------------------------------------------------

class ApprovedHostActionsExpire(unittest.TestCase):
    def test_older_than_60_minutes_at_hand_out_expires(self):
        store, d = hub_with(cfg=json.loads(json.dumps(CFG)))
        a = ask_and_approve(store, d, START)
        got = d.state_for_doctor(NOW + 3601, task="approvals")
        self.assertEqual(got["approved"], [])
        row = store.one("SELECT status, result FROM doctor_approvals WHERE id=?", (a["id"],))
        self.assertEqual(row["status"], "expired")
        msgs = [m["text"] for m in store.rows("SELECT text FROM doctor_msgs ORDER BY id")]
        self.assertTrue(any("超过 60 分钟" in m and "作废" in m for m in msgs), msgs)

    def test_within_60_minutes_is_handed_out_and_kube_actions_never_age_out(self):
        store, d = hub_with(cfg=json.loads(json.dumps(CFG)))
        a = ask_and_approve(store, d, START)
        self.assertEqual([x["id"] for x in d.state_for_doctor(NOW + 3500, task="approvals")["approved"]], [a["id"]])
        k = ask_and_approve(store, d, T.ACT, fp="fp-k")
        self.assertEqual([x["id"] for x in d.state_for_doctor(NOW + 7200, task="approvals")["approved"]], [k["id"]])


# --- 11: the hub re-reads doctor-config ----------------------------------------------------------------------

class HubReloadsConfig(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)

    def projected(self, cfg, gen):
        """What the kubelet does for a ConfigMap volume: ..<gen>/doctor.json, ..data -> ..<gen>, doctor.json -> ..data/doctor.json."""
        d = os.path.join(self.dir, f"..{gen}")
        os.mkdir(d)
        with open(os.path.join(d, "doctor.json"), "w") as f:
            f.write(cfg if isinstance(cfg, str) else json.dumps(cfg))
        tmp = os.path.join(self.dir, "..data_tmp")
        os.symlink(f"..{gen}", tmp)
        os.replace(tmp, os.path.join(self.dir, "..data"))  # the atomic swap
        link = os.path.join(self.dir, "doctor.json")
        if not os.path.islink(link):
            os.symlink("..data/doctor.json", link)
        return link

    def test_a_configmap_update_reaches_the_hub_without_a_restart(self):
        no_guests = {**CFG, "host_guests": {}}
        path = self.projected(no_guests, 1)
        logs = []
        store, d = hub_with(cfg_path=path, logs=logs)
        self.assertIsNone(d.host_refused(pb.normalize(H.SVC)))
        self.assertIsNotNone(d.host_refused(pb.normalize(START)))  # not listed yet
        self.projected(CFG, 2)  # the owner adds the guest: Argo CD syncs, the kubelet swaps ..data
        self.assertIsNone(d.host_refused(pb.normalize(START)))

    def test_a_config_that_does_not_parse_turns_host_actions_off(self):
        path = self.projected(CFG, 1)
        logs = []
        store, d = hub_with(cfg_path=path, logs=logs)
        self.assertIsNone(d.host_refused(pb.normalize(START)))
        self.projected('{"hosts": {', 2)
        self.assertIsNotNone(d.host_refused(pb.normalize(START)))
        self.assertIsNotNone(d.host_refused(pb.normalize(H.SVC)))
        self.assertTrue(any("unreadable" in l for l in logs), logs)
        self.assertEqual(d.state_for_doctor(NOW, task="approvals").get("probe_hosts"), None)  # no hosts: no probe
        self.projected(CFG, 3)  # fixed
        self.assertIsNone(d.host_refused(pb.normalize(START)))

    def test_a_missing_file_is_closed_too(self):
        store, d = hub_with(cfg_path=os.path.join(self.dir, "nope.json"))
        self.assertIsNotNone(d.host_refused(pb.normalize(START)))


# --- 12, 13, 19: down targets --------------------------------------------------------------------------------

class DownTargets(H.PromPatch):
    def run_check(self, cfg=CFG, access=H.OK_ACCESS, **kw):
        self.prom(heartbeat=60, **kw)
        return checks.check_hosts(self.ctx(cfg=cfg, access=access))

    def test_one_machine_down_is_one_finding_per_ip(self):
        out = self.run_check(down=[{"job": "pve-hosts", "instance": "pve01"}, {"job": "host-process", "instance": "192.168.10.20:9256"},
                                   {"job": "host-node", "instance": "192.168.10.63:9100", "host": "orca01"},
                                   {"job": "host-process", "instance": "192.168.10.63:9256"}])
        self.assertEqual(sorted(f["target"]["name"] for f in out), ["orca01", "pve01"])
        pve01 = [f for f in out if f["target"]["name"] == "pve01"][0]
        self.assertEqual(pve01["evidence"]["jobs"], ["host-process", "pve-hosts"])
        self.assertEqual(pve01["evidence"]["ip"], "192.168.10.20")

    def test_the_down_query_covers_every_host_job(self):
        p = self.prom(heartbeat=60)
        checks.check_hosts(self.ctx(access=H.OK_ACCESS))
        self.assertIn('max_over_time(up{job=~"pve-hosts|host-.*"}[10m]) == 0', p.queries)

    def test_roaming_still_never(self):
        self.assertEqual(self.run_check(down=[{"job": "host-gpu-roaming", "instance": "192.168.10.61:9835"}]), [])

    def test_proxmox_host_down_folds_its_guests_and_proposes_nothing_futile(self):
        out = self.run_check(down=[{"job": "pve-hosts", "instance": "pve01"},
                                   {"job": "host-node", "instance": "192.168.10.60:9100", "host": "media01"},
                                   {"job": "host-process", "instance": "192.168.10.60:9256"}])
        self.assertEqual([f["target"]["name"] for f in out], ["pve01"])
        f = out[0]
        self.assertEqual(f["fix"], [])
        self.assertIn("guest 也一起停了", f["summary"])
        self.assertIn("media01", f["summary"])
        self.assertEqual(f["evidence"]["guests_down"], ["media01"])

    def test_guest_down_on_a_running_host_still_proposes(self):
        out = self.run_check(down=[{"job": "host-node", "instance": "192.168.10.60:9100", "host": "media01"}])
        self.assertEqual(out[0]["fix"], [START])

    def run_all_with_alert(self, cfg, hosts_fn, alert_job="pve-hosts"):
        c = self.ctx(cfg=cfg, access=H.OK_ACCESS)
        c.down_ephemeral_nodes = lambda: set()  # no cluster here
        prev = checks.urllib.request.urlopen
        alert = [{"labels": {"alertname": "TargetDown", "severity": "warning", "job": alert_job}, "annotations": {}, "receivers": [{"name": "slack"}]}]

        class R:
            def __enter__(s):
                return s

            def __exit__(s, *a):
                return False

            def read(s, *a):
                return json.dumps(alert).encode()
        checks.urllib.request.urlopen = lambda *a, **k: R()
        self.addCleanup(setattr, checks.urllib.request, "urlopen", prev)
        found, status = checks.run_all(c, [("alerts", checks.check_alerts), ("hosts", hosts_fn)])
        return [f for f in found if f["check"] == "alerts"], status

    def test_target_down_covered_only_when_the_hosts_check_ran_fine(self):
        self.prom(heartbeat=60)
        cfg = {**CFG, "alertmanager_url": "http://am.test"}
        alerts, status = self.run_all_with_alert(cfg, checks.check_hosts)
        self.assertEqual((alerts, status["hosts"]), ([], "ok"))  # hosts ran first and fine: covered

        def broken(c):
            raise RuntimeError("Prometheus down")
        alerts, status = self.run_all_with_alert(cfg, broken)
        self.assertEqual([f["target"]["name"] for f in alerts], ["TargetDown"])  # the alert is the only report now
        alerts, _ = self.run_all_with_alert({**cfg, "prometheus_url": ""}, checks.check_hosts)
        self.assertEqual([f["target"]["name"] for f in alerts], ["TargetDown"])


# --- 14, 18: filesystems -------------------------------------------------------------------------------------

class Filesystems(H.PromPatch):
    def test_nan_and_non_positive_sizes_are_skipped(self):
        m = lambda mp: {"job": "pve-hosts", "instance": "pve01", "mountpoint": mp, "fstype": "ext4", "device": "/dev/x"}  # noqa: E731
        size = [H.series(m("/a"), "NaN"), H.series(m("/b"), 0), H.series(m("/c"), 1000), H.series(m("/d"), "+Inf"), H.series(m("/e"), 1000)]
        avail = [H.series(m("/a"), 1), H.series(m("/b"), 0), H.series(m("/c"), "NaN"), H.series(m("/d"), 1), H.series(m("/e"), 10)]
        self.prom(heartbeat=60, raw_fs=(size, avail))
        out = checks.check_hosts(self.ctx(access=H.OK_ACCESS))
        self.assertEqual([f["target"]["name"] for f in out], ["pve01:/e"])

    def test_zfs_one_finding_per_pool_and_plain_fuse_skipped(self):
        self.prom(heartbeat=60, fss=[H.fs("pve01", "/", 91, job="pve-hosts", fstype="zfs", device="rpool/ROOT/pve-1"),
                                     H.fs("pve01", "/rpool/data", 93, job="pve-hosts", fstype="zfs", device="rpool/data"),
                                     H.fs("pve01", "/rpool/data/subvol-102-disk-0", 97, job="pve-hosts", fstype="zfs", device="rpool/data/subvol-102-disk-0"),
                                     H.fs("pve01", "/tank", 92, job="pve-hosts", fstype="zfs", device="tank"),
                                     H.fs("pve01", "/etc/pve", 99, job="pve-hosts", fstype="fuse", device="/dev/fuse")])
        out = {f["target"]["name"]: f for f in checks.check_hosts(self.ctx(access=H.OK_ACCESS))}
        self.assertEqual(sorted(out), ["pve01:zfs:rpool", "pve01:zfs:tank"])
        self.assertEqual(out["pve01:zfs:rpool"]["evidence"]["used_percent"], 97.0)  # the fullest dataset
        self.assertEqual(out["pve01:zfs:rpool"]["severity"], "critical")
        self.assertIn("ZFS 池 rpool", out["pve01:zfs:rpool"]["summary"])


# --- 16: before setup, and hosts whose probe failed ----------------------------------------------------------

class BeforeSetup(H.PromPatch):
    def test_not_installed_is_one_note(self):
        self.prom(heartbeat=60)
        acc = {h: {"ts": NOW - 600, "ok": False, "error": hosts.NOT_INSTALLED} for h in CFG["hosts"]}
        c = self.ctx(access=acc)
        self.assertEqual(checks.check_hosts(c), [])
        notes = [n for n in c.notes if "主机动作还没装" in n]
        self.assertEqual(len(notes), 1)
        self.assertIn("pve01", notes[0])

    def test_no_proposal_for_a_host_whose_probe_failed(self):
        self.prom(heartbeat=60, down=[{"job": "host-node", "instance": "192.168.10.60:9100", "host": "media01"}])
        acc = {**H.OK_ACCESS, "pve01": {"ts": NOW - 600, "ok": False, "error": "退出码 255：Permission denied (publickey)"}}
        out = {f["target"]["name"]: f for f in checks.check_hosts(self.ctx(access=acc))}
        self.assertEqual(out["media01"]["fix"], [])
        self.assertTrue(any("没有提议启动" in m and "publickey" in m for m in out["media01"]["manual"]), out["media01"]["manual"])
        acc = {h: {"ts": NOW - 600, "ok": False, "error": hosts.NOT_INSTALLED} for h in CFG["hosts"]}
        out = {f["target"]["name"]: f for f in checks.check_hosts(self.ctx(access=acc))}
        self.assertEqual(out["media01"]["fix"], [])
        self.assertTrue(any("还没装" in m for m in out["media01"]["manual"]))


class LimaNoProposalWhenUnreachable(T.Base):
    def test_lima_node_on_an_unreachable_host(self):
        self.o["nodes"] = [H.lima_node(False, NOW - 900)]
        c = T.ctx(self.api, cfg=CFG)
        c.host_access = {"macmini": {"ts": NOW - 600, "ok": False, "error": "退出码 255"}}
        f = checks.check_nodes(c)[0]
        self.assertEqual(f["fix"], [])
        self.assertTrue(any("没有提议 lima_restart" in m for m in f["manual"]))


# --- the heartbeat's own health (item 1, the agents side) -----------------------------------------------------

class HeartbeatCannotTell(H.PromPatch):
    def test_webhook_missing_or_post_failed_warns(self):
        for kw, word in (({"webhook_missing": 1}, "webhook"), ({"post_failed": 1}, "失败")):
            self.prom(heartbeat=60, **kw)
            out = checks.check_hosts(self.ctx(access=H.OK_ACCESS))
            self.assertEqual([(f["target"]["kind"], f["severity"]) for f in out], [("Heartbeat", "warning")], kw)
            self.assertIn(word, out[0]["summary"])
        self.prom(heartbeat=60, webhook_missing=1, post_failed=1)
        out = checks.check_hosts(self.ctx(access=H.OK_ACCESS))
        self.assertEqual(len({f["fp"] for f in out}), 2)
        self.prom(heartbeat=60)
        self.assertEqual(checks.check_hosts(self.ctx(access=H.OK_ACCESS)), [])


# --- 17: repeated /done ---------------------------------------------------------------------------------------

class RepeatedDone(unittest.TestCase):
    def test_done_on_unknown_only_when_the_hub_set_it(self):
        store, d = hub_with(cfg=json.loads(json.dumps(CFG)))
        a = ask_and_approve(store, d, START)
        d.state_for_doctor(NOW + 10, task="approvals")
        # the doctor's timeout result: unknown, with ok=0
        self.assertEqual(d.approval_done(a["id"], {"ok": False, "unknown": True, "result": "超时"}, NOW + 20)[0], 200)
        n = len(json.loads(d.incident(a["incident_id"])["actions"]))
        self.assertEqual(d.approval_done(a["id"], {"ok": False, "unknown": True, "result": "超时"}, NOW + 30),
                         (200, {"ok": True, "ignored": "already recorded"}))
        self.assertEqual(len(json.loads(d.incident(a["incident_id"])["actions"])), n)  # recorded once

    def test_late_result_after_the_hubs_own_unknown_is_taken(self):
        store, d = hub_with(cfg=json.loads(json.dumps(CFG)))
        a = ask_and_approve(store, d, START)
        d.state_for_doctor(NOW + 10, task="approvals")
        d.tick(NOW + 10 + doctor_hub.UNKNOWN_AFTER + 1)  # reconcile: unknown, ok IS NULL
        self.assertEqual(store.one("SELECT status, ok FROM doctor_approvals WHERE id=?", (a["id"],))["ok"], None)
        self.assertEqual(d.approval_done(a["id"], {"ok": True, "result": "已启动"}, NOW + 700)[0], 200)
        self.assertEqual(store.one("SELECT status FROM doctor_approvals WHERE id=?", (a["id"],))["status"], "done")


# --- 20: "节点已恢复，未执行" is skipped ---------------------------------------------------------------------

class ReadyAgainIsSkipped(T.Base, H.KeyDir):
    def setUp(self):
        T.Base.setUp(self)
        H.KeyDir.setUp(self)

    def test_reaches_the_hub_as_skipped(self):
        self.o["nodes"] = [H.lima_node(True, NOW - 60)]
        h = H.ProbeHub(approved=[{"id": 9, "fp": "f", "action": LIMA}])
        doctor.run_approvals(self.api.client, h, mode="fix", cfg=CFG, now=NOW, image="img", ssh=H.FakeSSH())
        self.assertEqual((h.done[9]["ok"], h.done[9].get("skipped"), h.done[9]["result"]), (False, True, "节点已恢复，未执行"))
        store, d = hub_with(cfg=json.loads(json.dumps(CFG)))
        a = ask_and_approve(store, d, LIMA)
        d.state_for_doctor(NOW + 10, task="approvals")
        self.assertEqual(d.approval_done(a["id"], h.done[9], NOW + 20)[0], 200)
        row = store.one("SELECT status FROM doctor_approvals WHERE id=?", (a["id"],))
        self.assertEqual(row["status"], "skipped")
        last = store.rows("SELECT text FROM doctor_msgs ORDER BY id DESC LIMIT 1")[0]["text"]
        self.assertTrue(last.startswith("（已批准）⏭️"), last)
        self.assertNotEqual(d.incident(a["incident_id"])["status"], "needs_human")


# --- the lows: fullmatch, the token split in deploy/ -----------------------------------------------------------

class Lows(unittest.TestCase):
    def test_a_trailing_newline_never_passes(self):
        cfg = {**CFG, "hosts": {**CFG["hosts"], "pve01": {"ip": "192.168.10.20\n", "user": "doctor"}}}
        self.assertIsNone(hosts.host_entry(cfg, "pve01"))
        cfg = {**CFG, "hosts": {**CFG["hosts"], "pve01": {"ip": "192.168.10.20", "user": "doctor\n"}}}
        self.assertIsNone(hosts.host_entry(cfg, "pve01"))
        self.assertFalse(hosts.valid_args("pve_guest_start", {"host": "pve01", "vmid": "120\n"}))
        self.assertFalse(hosts.valid_args("pve_guest_start", {"host": "pve01\n", "vmid": "120"}))
        self.assertTrue(hosts.valid_args("pve_guest_start", {"host": "pve01", "vmid": "120"}))
        self.assertNotIn("pve01\n", hosts.probe({"hosts": {"pve01\n": {"ip": "192.168.10.20", "user": "doctor"}}}))

    def test_each_cronjob_mounts_only_its_own_token(self):
        docs = {m.group(1): d for d in _yaml_docs("doctor.yaml")
                for m in [re.search(r"^metadata: \{name: ([\w-]+)\}", d, re.M)] if m}

        def env(name):  # flow-style env entries: `- {name: X, ...}` -> {X: the rest}
            return dict(re.findall(r"^\s+- \{name: ([A-Z_]+), (.*)\}\s*(?:#.*)?$", docs[name], re.M))
        self.assertIn("DOCTOR_TOKEN", env("doctor"))
        self.assertNotIn("DOCTOR_APPROVALS_TOKEN", env("doctor"))
        self.assertIn("DOCTOR_APPROVALS_TOKEN", env("doctor-approvals"))
        self.assertNotIn("DOCTOR_TOKEN", env("doctor-approvals"))
        self.assertEqual(env("doctor-approvals")["DOCTOR_APPROVALS_TOKEN"],
                         "valueFrom: {secretKeyRef: {name: internal, key: DOCTOR_APPROVALS_TOKEN}}")

    def test_the_approvals_task_sends_its_own_token(self):
        import importlib
        old = {k: os.environ.get(k) for k in ("DOCTOR_TASK", "DOCTOR_TOKEN", "DOCTOR_APPROVALS_TOKEN")}
        try:
            os.environ.update(DOCTOR_TASK="approvals", DOCTOR_TOKEN="c", DOCTOR_APPROVALS_TOKEN="a")
            self.assertEqual(importlib.reload(doctor).TOKEN, "a")
            os.environ["DOCTOR_TASK"] = "check"
            self.assertEqual(importlib.reload(doctor).TOKEN, "c")
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
            importlib.reload(doctor)


def _yaml_docs(name):
    """deploy/<name> split into its YAML documents (CI is stdlib-only: no PyYAML)."""
    with open(os.path.join(REPO, "deploy", name)) as f:
        return re.split(r"^---\s*$", f.read(), flags=re.M)


class ShippedConfig(unittest.TestCase):
    """deploy/config.yaml's doctor-config: filled from the live hosts (2026-12-12), every entry consistent."""

    def cfg(self):
        doc = [d for d in _yaml_docs("config.yaml") if re.search(r"^metadata: \{name: doctor-config\}", d, re.M)][0]
        block = doc.split("  doctor.json: |\n", 1)[1]
        return json.loads(textwrap.dedent("".join(l + "\n" for l in block.split("\n") if l.startswith("    ") or not l.strip())))

    def test_allowlists(self):
        c = self.cfg()
        g = {ip: (v["host"], v["vmid"], v["kind"], v["name"]) for ip, v in c["host_guests"].items()}
        self.assertEqual(g, {"192.168.10.56": ("pve01", 102, "lxc", "uptime-kuma"), "192.168.10.57": ("pve01", 103, "lxc", "glances"),
                             "192.168.10.59": ("pve01", 105, "lxc", "pbs"), "192.168.10.60": ("pve01", 106, "qemu", "media01"),
                             "192.168.10.62": ("pve01", 108, "lxc", "scrutiny"), "192.168.10.63": ("pve01", 107, "qemu", "orca01"),
                             "192.168.10.64": ("pve02", 109, "qemu", "orca02")})
        self.assertIn("192.168.10.58", c["host_guests"]["192.168.10.60"]["needs"])
        self.assertEqual(c["lima_nodes"], {"k8s03macmini": {"host": "macmini", "instance": "k8s03macmini", "vm_ip": "192.168.10.32"}})
        units = ["prometheus-node-exporter.service", "prometheus-process-exporter.service"]
        self.assertEqual(c["host_services"], {"pve01": units, "pve02": units})
        cfg = checks.load_config(os.devnull)
        cfg.update(c)
        for ip, v in c["host_guests"].items():
            self.assertIsNone(hosts.allowed({"type": "pve_guest_start", "args": {"host": v["host"], "vmid": str(v["vmid"])}}, cfg))
        self.assertIsNone(hosts.allowed(pb.normalize(LIMA), cfg))
        for h, us in c["host_services"].items():
            for u in us:
                self.assertIsNone(hosts.allowed({"type": "host_service_restart", "args": {"host": h, "unit": u}}, cfg))


if __name__ == "__main__":
    unittest.main()
