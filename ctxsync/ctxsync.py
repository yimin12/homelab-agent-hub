#!/usr/bin/env python3
"""ctxsync: keeps the context index (context-api, develop.md 30) in step with this host's agent files, and
applies the edits and deletions made in the dashboard. Standard library only; runs under launchd (macOS)
or a systemd user unit (Linux).

The files here are the master copy. Every loop:
  1. collect: walk the known locations (model.PATTERNS; plugin skills only for the plugins enabled in
     ~/.claude/settings.json), hash every file. A file that looks like it holds
     a credential (model.looks_secret) is reported as blocked, and its content never leaves the host.
  2. POST /api/sync/manifest; upload the contents the server asks for.
  3. apply the ops it returned: update only if the file still has the hash the edit was based on
     (otherwise "conflict"), delete by moving into ~/.claude/context-backups/ (nothing is unlinked), and
     back up the old file before every write. Report each result; a repeated op is recognised and is
     not applied twice.

Config (environment, or ~/.config/ctxsync/env with KEY=VALUE lines):
  CTX_URL            https://context.dev.example.com
  CTX_HOST           mbp | orca01 | orca02
  CTX_PROJECT_ROOTS  colon-separated globs of folders holding projects (default ~/project)
  CTX_INTERVAL       seconds between loops (default 60)
Token: macOS Keychain service "homelab-context-sync" (account = CTX_HOST), else ~/.config/ctxsync/token
(mode 0600).
"""
import fcntl
import glob
import json
import os
import shutil
import ssl
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.dirname(HERE)]
try:
    from ctxdb import model  # running from the repo
except ImportError:  # installed: model.py copied next to this file
    import model  # type: ignore

VERSION = "1"
HOME = os.path.expanduser("~")
CONF_DIR = os.path.join(HOME, ".config", "ctxsync")
BACKUPS = os.path.join(HOME, ".claude", "context-backups")
BACKUP_DAYS = 30


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


def load_env():
    p = os.path.join(CONF_DIR, "env")
    if os.path.exists(p):
        with open(p, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
        for line in lines:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def token(host):
    if sys.platform == "darwin":
        r = subprocess.run(["security", "find-generic-password", "-s", "homelab-context-sync", "-a", host, "-w"],
                           capture_output=True, text=True)
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout.strip()
    p = os.path.join(CONF_DIR, "token")
    if os.path.exists(p):
        if os.stat(p).st_mode & 0o077:
            sys.exit(f"{p} must be mode 0600")
        with open(p) as fh:
            return fh.read().strip()
    sys.exit("no sync token (Keychain homelab-context-sync, or ~/.config/ctxsync/token)")


# -- collect -------------------------------------------------------------------------------------------------
def rel(abspath):
    return "~/" + os.path.relpath(abspath, HOME)


def under_home(p):
    real = os.path.realpath(p)
    return real == HOME or real.startswith(HOME + os.sep)


def read_json(path, key):
    """`key` of the JSON object in `path`, if it is an object; {} otherwise. A file in a shape this does not
    know must cost the plugin skills only, never the whole sync."""
    try:
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
    except (OSError, ValueError):
        return {}
    v = d.get(key) if isinstance(d, dict) else None
    return v if isinstance(v, dict) else {}


def plugin_skill_globs():
    """Skills of the Claude Code plugins that are installed and enabled for the user (not every plugin a
    marketplace offers), plus the plugins claude.ai syncs down."""
    plugins = os.path.join(HOME, ".claude", "plugins")
    enabled = read_json(os.path.join(HOME, ".claude", "settings.json"), "enabledPlugins")
    installed = read_json(os.path.join(plugins, "installed_plugins.json"), "plugins")
    out = []
    for key, entries in installed.items():
        if enabled.get(key) is not True or not isinstance(entries, list):
            continue
        for e in entries:
            path = e.get("installPath") if isinstance(e, dict) else None
            if isinstance(path, str) and e.get("scope") == "user" and path.startswith(os.path.join(plugins, "cache") + os.sep):
                out.append(os.path.join(glob.escape(path), "skills", "*", "SKILL.md"))
    return out + ["~/.claude/plugins/synced/*/*/skills/*/SKILL.md"]


def candidates(project_roots):
    pats = ["~/.claude/CLAUDE.md", "~/CLAUDE.md", "~/AGENTS.md", "~/.codex/AGENTS.md", "~/.claude/agents/*.md",
            "~/.claude/skills/*/SKILL.md", "~/.claude/skills/*/*/SKILL.md",
            # After ~/.claude/skills: a skill linked from there into ~/.agents/skills is indexed once, under its
            # ~/.claude path (see `real` below).
            "~/.agents/skills/*/SKILL.md", "~/.agents/skills/*/*/SKILL.md",
            "~/.codex/skills/*/SKILL.md", "~/.codex/skills/*/*/SKILL.md",
            "~/.claude/projects/*/memory/*.md", "~/agent-skills/tools.json"] + plugin_skill_globs()
    for root in project_roots:
        root = root.rstrip("/")
        pats += [f"{root}/*/CLAUDE.md", f"{root}/*/AGENTS.md", f"{root}/*/.claude/agents/*.md"]
    seen, real = set(), set()
    for pat in pats:
        for p in sorted(glob.glob(os.path.expanduser(pat))):
            if p in seen or not os.path.isfile(p) or not under_home(p):
                continue
            seen.add(p)
            r = rel(p)
            if not model.safe_path(r):
                continue
            if model.classify(r) == "skill":
                rp = os.path.realpath(p)
                if rp in real:
                    continue
                real.add(rp)
            yield p, r


def collect(project_roots):
    files = {}
    for p, r in candidates(project_roots):
        try:
            st = os.stat(p)
            with open(p, "rb") as fh:
                raw = fh.read(model.MAX_BYTES + 1)
        except OSError:
            continue
        # Too large, not UTF-8 or credential-like: listed as blocked (visible in the dashboard), content stays here.
        try:
            text = raw.decode("utf-8") if len(raw) <= model.MAX_BYTES else ""
        except UnicodeDecodeError:
            text = ""
        blocked = not text and bool(raw) or model.looks_secret(text)
        if blocked:
            text = raw.decode("utf-8", "replace")
        real = rel(os.path.realpath(p))  # differs when the file is reached through a link
        files[r] = {"path": r, "abs": p, "sha": model.sha(text), "bytes": len(raw), "mtime": st.st_mtime,
                    "blocked": blocked, "text": None if blocked else text, "real": real if real != r else None}
    return files


# -- ops -----------------------------------------------------------------------------------------------------
def backup(abspath, op_id):
    dest = os.path.join(BACKUPS, time.strftime("%Y%m%d-%H%M%S") + f"-op{op_id}", os.path.relpath(abspath, HOME))
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    return dest


def write_atomic(path, text):
    mode = os.stat(path).st_mode & 0o777 if os.path.exists(path) else 0o644
    tmp = f"{path}.ctxsync-{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def drop_memory_pointer(mem_path, op_id):
    """Deleting a memory file also removes its line from that project's MEMORY.md index."""
    idx = os.path.join(os.path.dirname(mem_path), "MEMORY.md")
    name = os.path.basename(mem_path)
    if not os.path.isfile(idx) or name == "MEMORY.md":
        return
    with open(idx, encoding="utf-8") as fh:
        lines = fh.read().splitlines(keepends=True)
    keep = [ln for ln in lines if f"]({name})" not in ln]
    if len(keep) != len(lines):
        shutil.copy2(idx, backup(idx, op_id))
        write_atomic(idx, "".join(keep))


def apply_op(op, files):
    """Returns (state, result)."""
    path = op.get("path")
    if not model.writable(path):
        return "failed", "path not allowed on this host"
    abspath = os.path.join(HOME, path[2:])
    if not under_home(abspath if os.path.exists(abspath) else os.path.dirname(abspath)):
        return "failed", "path leaves the home folder"
    if model.repo_managed(rel(os.path.realpath(abspath))):  # the server marks these read-only; a queued op too
        return "failed", "managed by the agent-skills repo: change it in ~/agent-skills on the laptop, commit and push"
    cur = files.get(path)
    if op["action"] == "update":
        text = op.get("content")
        if not isinstance(text, str) or model.looks_secret(text):
            return "failed", "refused content"
        if cur is None:
            return "conflict", "the file no longer exists on this host"
        if cur["sha"] == model.sha(text):
            return "done", "already up to date"
        if cur["sha"] != op.get("base_sha"):
            return "conflict", "the file changed on the host after it was opened in the dashboard"
        shutil.copy2(abspath, backup(abspath, op["id"]))
        write_atomic(os.path.realpath(abspath), text)
        return "done", "written (old version in ~/.claude/context-backups)"
    if op["action"] == "delete":
        if cur is None and not os.path.lexists(abspath):
            return "done", "already gone"
        if cur is None:  # there but not collected (unreadable, not UTF-8, outside the roots): cannot verify it
            return "conflict", "the file on the host is not the one indexed (unreadable or moved); not deleted"
        if cur["sha"] != op.get("base_sha"):
            return "conflict", "the file changed on the host after it was opened in the dashboard"
        target = abspath
        if model.classify(path) == "skill":
            target = os.path.dirname(abspath)  # a skill is its whole folder (or the symlink to it)
        linked = os.path.islink(target)
        dest = backup(target, op["id"])
        shutil.move(target, dest)
        if model.classify(path) == "memory":
            drop_memory_pointer(abspath, op["id"])
        # A link out of ~/.claude/skills (usually into ~/.agents/skills, which Codex reads): only the link goes,
        # and the folder it pointed to is indexed under its own path on the next pass.
        return "done", f"moved to {rel(dest)}" + ("; that was a link, the folder it points to is still there" if linked else "")
    return "failed", "unknown action"


def prune_backups():
    if not os.path.isdir(BACKUPS):
        return
    cutoff = time.time() - BACKUP_DAYS * 86400
    for d in os.listdir(BACKUPS):
        p = os.path.join(BACKUPS, d)
        if os.path.isdir(p) and os.path.getmtime(p) < cutoff:
            shutil.rmtree(p, ignore_errors=True)


# -- client --------------------------------------------------------------------------------------------------
class Client:
    def __init__(self, url, host, tok):
        self.url, self.host, self.tok = url.rstrip("/"), host, tok
        self.ctx = ssl.create_default_context()

    def post(self, path, body):
        req = urllib.request.Request(self.url + path, data=json.dumps(body).encode(), method="POST", headers={
            "Content-Type": "application/json", "Authorization": f"Bearer {self.tok}", "X-Ctx-Host": self.host})
        with urllib.request.urlopen(req, timeout=60, context=self.ctx) as r:
            return json.loads(r.read() or b"{}")


def once(client, roots):
    # One pass at a time per host (the daemon and a manual `once` could otherwise both apply the same op).
    os.makedirs(CONF_DIR, exist_ok=True)
    with open(os.path.join(CONF_DIR, "lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _once(client, roots)


def _once(client, roots):
    files = collect(roots)
    man = [{k: f[k] for k in ("path", "sha", "bytes", "mtime", "blocked", "real")} for f in files.values()]
    resp = client.post("/api/sync/manifest", {"version": VERSION, "files": man})
    need = [p for p in resp.get("need", []) if p in files and not files[p]["blocked"]]
    batch, size = [], 0
    for p in need:
        f = files[p]
        batch.append({"path": p, "content": f["text"], "mtime": f["mtime"], "real": f["real"]})
        size += f["bytes"]
        if size > 2_000_000:
            client.post("/api/sync/upload", {"files": batch})
            batch, size = [], 0
    if batch:
        client.post("/api/sync/upload", {"files": batch})
    applied = 0
    for op in resp.get("ops", []):
        try:
            state, result = apply_op(op, files)
        except OSError as exc:
            state, result = "failed", f"{type(exc).__name__}: {exc}"[:300]
        log(f"op {op['id']} {op['action']} {op['path']}: {state} ({result})")
        client.post(f"/api/sync/ops/{op['id']}", {"state": state, "result": result})
        applied += 1
    return {"files": len(files), "uploaded": len(need), "ops": applied}


def main():
    load_env()
    host = os.environ.get("CTX_HOST", "")
    url = os.environ.get("CTX_URL", "https://context.dev.example.com")
    roots = [r for r in os.environ.get("CTX_PROJECT_ROOTS", "~/project").split(":") if r]
    interval = max(15, int(os.environ.get("CTX_INTERVAL", "60")))
    if not host:
        sys.exit("CTX_HOST is required")
    if len(sys.argv) > 1 and sys.argv[1] == "list":  # what would be indexed, no network
        for f in collect(roots).values():
            print(("BLOCKED " if f["blocked"] else "        ") + f["path"])
        return
    client = Client(url, host, token(host))
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    if mode == "once":
        print(json.dumps(once(client, roots)))
        return
    log(f"ctxsync {VERSION} for {host} -> {url}")
    last_prune = 0
    while True:
        try:
            r = once(client, roots)
            if r["uploaded"] or r["ops"]:
                log(f"synced: {r}")
            if r["ops"]:
                continue  # re-index what the ops changed right away
        except urllib.error.HTTPError as exc:
            log(f"server said {exc.code}: {exc.read()[:200]!r}")
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            log(f"offline: {exc}")
        except Exception:  # noqa: BLE001
            traceback.print_exc()
        if time.time() - last_prune > 86400:
            prune_backups()
            last_prune = time.time()
        time.sleep(interval)


if __name__ == "__main__":
    main()
