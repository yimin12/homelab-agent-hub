"""The doctor's host actions (phase 2, user 2026-12-11): typed actions on the homelab hosts, always tier 2.

  pve_guest_start(host, vmid)          start a stopped Proxmox guest (qemu or lxc) listed in host_guests
  lima_restart(host, instance)         stop -f and start a Lima VM listed in lima_nodes (the Mac mini's k3s node)
  host_service_restart(host, unit)     restart a systemd unit listed in host_services

They are never tier 1, never run by the hourly check task and never in report mode: only the approvals task
runs one, after the owner approved it in Slack or on the dashboard. The hub and the playbook check every
action against the same allowlists in doctor-config (allowed()), and the hosts check them once more: the SSH
key is pinned to a forced command (homelab hosts/doctor-hostaction) that only knows these verbs and reads
its own allowlist file.

Execution: `ssh … <user>@<ip> <verb> <arg>` as an argv list (no shell anywhere on our side), arguments only
from the validated allowlist values, 120 s timeout. Exit 0 ok, 3 the host refused (a precondition is not
met), 2 the host rejected the command, anything else failed; a timeout is `unknown` (it may have run).

Host access probe: once an hour (the hub says when) the approvals task runs `ping` on every host in `hosts`
and reports ok/failed per host; the hosts check turns a stale or failed result into a finding."""
import os
import re
import subprocess

KEY_DIR = os.environ.get("DOCTOR_SSH_DIR", "/etc/doctor-ssh")
TIMEOUT = 120
PROBE_TIMEOUT = 30
OUT_TAIL = 4096
NOT_INSTALLED = "host actions are not installed"

TYPES = ("pve_guest_start", "lima_restart", "host_service_restart")
ARGS = {"pve_guest_start": ("host", "vmid"), "lima_restart": ("host", "instance"), "host_service_restart": ("host", "unit")}
KIND = {"pve_guest_start": "Guest", "lima_restart": "LimaVM", "host_service_restart": "Service"}
TARGET_ARG = {"pve_guest_start": "vmid", "lima_restart": "instance", "host_service_restart": "unit"}
VERB = {"pve_guest_start": "pve-guest-start", "lima_restart": "lima-restart", "host_service_restart": "service-restart"}
# Every argument fits the forced command's own rules (A-Za-z0-9_.@-, no leading '-', 1-64 chars). Always
# fullmatch: re.match with ^…$ would let a trailing newline through.
ARG_RX = {"host": re.compile(r"[a-z0-9][a-z0-9-]{0,62}"), "vmid": re.compile(r"[1-9][0-9]{1,8}"),
          "instance": re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"),
          "unit": re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,63}")}
USER_RX = re.compile(r"[a-z_][a-z0-9_-]{0,31}")
IP_RX = re.compile(r"(?:(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])\.){3}(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])")
OK_TEXT = {"pve_guest_start": "已启动", "lima_restart": "已开始，下一轮巡检确认节点是否恢复",
           "host_service_restart": "已重启"}


def valid_args(t, args):
    return all(isinstance(args.get(k), str) and ARG_RX[k].fullmatch(args[k]) for k in ARGS[t])


def host_entry(cfg, host):
    """(user, ip) of a host in cfg `hosts`, or None when it is missing or malformed."""
    h = (cfg.get("hosts") or {}).get(host) if isinstance(cfg.get("hosts"), dict) else None
    if not isinstance(h, dict) or not isinstance(h.get("user"), str) or not isinstance(h.get("ip"), str):
        return None
    if not USER_RX.fullmatch(h["user"]) or not IP_RX.fullmatch(h["ip"]):
        return None
    return h["user"], h["ip"]


def lima_node(cfg, host, instance):
    """The k3s node name whose Lima VM is (host, instance), or None."""
    for node, v in (cfg.get("lima_nodes") or {}).items() if isinstance(cfg.get("lima_nodes"), dict) else ():
        if isinstance(v, dict) and v.get("host") == host and v.get("instance") == instance:
            return node
    return None


def allowed(a, cfg):
    """None when the (normalized) host action is on the allowlists of doctor-config, else why not."""
    t, args = a["type"], a["args"]
    host = args["host"]
    if host_entry(cfg, host) is None:
        return f"主机 {host} 不在 doctor-config 的 hosts 里"
    if t == "pve_guest_start":
        guests = cfg.get("host_guests") if isinstance(cfg.get("host_guests"), dict) else {}
        if not any(isinstance(g, dict) and g.get("host") == host and str(g.get("vmid")) == args["vmid"]
                   and g.get("kind") in ("qemu", "lxc") for g in guests.values()):
            return f"{host} 上的 guest {args['vmid']} 不在 host_guests 里"
    elif t == "lima_restart":
        if lima_node(cfg, host, args["instance"]) is None:
            return f"{host} 上的 Lima 实例 {args['instance']} 不在 lima_nodes 里"
    elif t == "host_service_restart":
        svc = cfg.get("host_services") if isinstance(cfg.get("host_services"), dict) else {}
        units = svc.get(host) if isinstance(svc.get(host), list) else []
        if args["unit"] not in units:
            return f"{host} 上的服务 {args['unit']} 不在 host_services 里"
    else:
        return "不是主机动作"
    return None


def key_files():
    return os.path.join(KEY_DIR, "id_ed25519"), os.path.join(KEY_DIR, "known_hosts")


def installed():
    return all(os.path.isfile(p) for p in key_files())


def ssh_argv(user, ip, *words):
    key, known = key_files()
    return ["ssh", "-i", key, "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
            "-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known}", "-o", "HostKeyAlgorithms=ssh-ed25519",
            f"{user}@{ip}", *words]


def action_argv(a, cfg):
    """The argv of an allowed action (ValueError when it is not allowed: never built from anything else)."""
    why = allowed(a, cfg) if a.get("type") in TYPES and valid_args(a["type"], a.get("args") or {}) else "动作不合规"
    if why:
        raise ValueError(why)
    user, ip = host_entry(cfg, a["args"]["host"])
    return ssh_argv(user, ip, VERB[a["type"]], a["args"][TARGET_ARG[a["type"]]])


def _text(b):
    if b is None:
        return ""
    return b.decode("utf-8", "replace") if isinstance(b, bytes) else str(b)


def scrub(text):
    from .doctor_diag import scrub as s  # late: doctor_diag imports the playbook, which imports this module
    return s(text)


def _log(argv, out, err, code):
    return scrub(f"$ {' '.join(argv[-2:])} -> {code}\n--- stdout\n{_text(out)[-OUT_TAIL:]}\n--- stderr\n{_text(err)[-OUT_TAIL:]}")


def _last_line(*texts):
    for t in texts:
        lines = [x.strip() for x in _text(t).splitlines() if x.strip()]
        if lines:
            return scrub(lines[-1])[:160]
    return ""


def _env():
    return {"PATH": "/usr/bin:/bin", "HOME": os.environ.get("HOME", "/home/agent"), "LANG": "C.UTF-8"}


def execute(a, cfg, runner=subprocess.run):
    """Run an allowed action on its host. -> {ok, result, log, forbidden?, unknown?, exit?}."""
    if not installed():
        return {"ok": False, "result": NOT_INSTALLED}
    try:
        argv = action_argv(a, cfg)
    except ValueError as e:
        return {"ok": False, "forbidden": True, "result": str(e)}
    try:
        p = runner(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=TIMEOUT, shell=False, env=_env())
    except subprocess.TimeoutExpired as e:
        return {"ok": False, "unknown": True, "result": f"超过 {TIMEOUT} 秒没有结束：结果未知，请到主机上检查",
                "log": _log(argv, e.stdout, e.stderr, "timeout")}
    except OSError as e:
        return {"ok": False, "result": f"ssh 启动失败：{type(e).__name__}"}
    code, out, err = p.returncode, p.stdout, p.stderr
    res = {"exit": code, "log": _log(argv, out, err, code)}
    last = _last_line(out, err)
    if code == 0:
        return {**res, "ok": True, "result": f"{OK_TEXT[a['type']]}（{a['args']['host']}）" + (f"：{last}" if last else "")}
    if code == 3:
        return {**res, "ok": False, "forbidden": True, "result": f"主机拒绝执行（前提不满足）" + (f"：{last}" if last else "")}
    if code == 2:
        return {**res, "ok": False, "forbidden": True, "result": "主机拒绝了这个命令（格式或名单不符）"}
    return {**res, "ok": False, "result": f"失败（退出码 {code}）" + (f"：{last}" if last else "")}


def probe(cfg, runner=subprocess.run):
    """`ping` on every host in cfg `hosts`. -> {host: {ok, error}}."""
    hosts = cfg.get("hosts") if isinstance(cfg.get("hosts"), dict) else {}
    out = {}
    for name in sorted(hosts):
        if not ARG_RX["host"].fullmatch(str(name)):
            continue
        h = host_entry(cfg, name)
        if h is None:
            out[name] = {"ok": False, "error": "doctor-config 里这台主机的 user/ip 不合规"}
            continue
        if not installed():
            out[name] = {"ok": False, "error": NOT_INSTALLED}
            continue
        try:
            p = runner(ssh_argv(*h, "ping"), stdin=subprocess.DEVNULL, capture_output=True, timeout=PROBE_TIMEOUT,
                       shell=False, env=_env())
        except subprocess.TimeoutExpired:
            out[name] = {"ok": False, "error": f"{PROBE_TIMEOUT} 秒没有回答"}
            continue
        except OSError as e:
            out[name] = {"ok": False, "error": f"ssh 启动失败：{type(e).__name__}"}
            continue
        if p.returncode == 0 and _text(p.stdout).strip() == "ok":
            out[name] = {"ok": True, "error": ""}
        else:
            out[name] = {"ok": False, "error": f"退出码 {p.returncode}" + (f"：{_last_line(p.stderr, p.stdout)}" if _last_line(p.stderr, p.stdout) else "")}
    return out
