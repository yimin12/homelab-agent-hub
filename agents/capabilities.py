"""Named capabilities of the Mac executor (D9): the only things a job bound to the Mac may ask for. No
arbitrary shell. Each capability has typed, bounded parameters; validate() is used by the hub when a
worker submits a job and again by the executor before it runs one (mac-executor imports this module).

Standard library only."""
import re
import urllib.parse

MAX_TEXT = 200_000


class ParamError(ValueError):
    pass


def _str(v, name, *, maxlen, minlen=1, pattern=None):
    if not isinstance(v, str):
        raise ParamError(f"{name} must be a string")
    if not minlen <= len(v) <= maxlen:
        raise ParamError(f"{name} must be {minlen}..{maxlen} characters")
    if "\x00" in v:
        raise ParamError(f"{name} contains a NUL byte")
    if pattern and not re.fullmatch(pattern, v):
        raise ParamError(f"{name} has an invalid format")
    return v


def _int(v, name, lo, hi):
    if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
        raise ParamError(f"{name} must be an integer {lo}..{hi}")
    return v


def rel_path(v, name="path", maxlen=300):
    """A relative path inside a root: no absolute paths, no '..', no hidden segments, no backslashes."""
    v = _str(v, name, maxlen=maxlen)
    if v.startswith(("/", "~")) or "\\" in v or re.search(r"[\x00-\x1f]", v):
        raise ParamError(f"{name} must be a relative path")
    parts = v.split("/")
    if any(p in ("", ".", "..") or p.startswith(".") for p in parts):
        raise ParamError(f"{name} may not contain empty, '.', '..' or hidden segments")
    return v


VIDEO_HOSTS = ("youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be", "music.youtube.com")


def _video_url(v):
    v = _str(v, "url", maxlen=500)
    u = urllib.parse.urlsplit(v)
    if u.scheme != "https" or (u.hostname or "").lower() not in VIDEO_HOSTS or u.username or u.port:
        raise ParamError("url must be an https YouTube link (other sites need a local file)")
    return v


def _transcribe(p):
    if ("url" in p) == ("path" in p):
        raise ParamError("give exactly one of url or path")
    if "url" in p:
        return {"url": _video_url(p["url"])}
    path = _str(p["path"], "path", maxlen=500)
    if not path.startswith("/") or "/../" in path + "/" or "\n" in path:
        raise ParamError("path must be an absolute path without '..'")
    return {"path": path}


def _obsidian_read(p):
    raw = p.get("path", "")
    out = {"vault": _str(p.get("vault"), "vault", maxlen=80, pattern=r"[^/\\.][^/\\]*"),
           # "" (or ".", "/") = the vault's top folder; a folder path returns its listing
           "path": "" if raw in ("", ".", "/") else rel_path(str(raw).rstrip("/") if isinstance(raw, str) else raw)}
    if "max_bytes" in p:
        out["max_bytes"] = _int(p["max_bytes"], "max_bytes", 1, MAX_TEXT)
    return out


def _obsidian_write(p):
    out = {"vault": _str(p.get("vault"), "vault", maxlen=80, pattern=r"[^/\\.][^/\\]*"),
           "path": rel_path(p.get("path")),
           "content": _str(p.get("content"), "content", maxlen=MAX_TEXT, minlen=0),
           "mode": p.get("mode", "create")}
    if out["mode"] not in ("create", "overwrite", "append"):
        raise ParamError("mode must be create, overwrite or append")
    if not out["path"].endswith((".md", ".txt", ".canvas", ".json")):
        raise ParamError("only .md, .txt, .canvas or .json files can be written")
    return out


def _claude_task(p):
    out = {"prompt": _str(p.get("prompt"), "prompt", maxlen=20_000),
           "timeout_min": _int(p.get("timeout_min", 20), "timeout_min", 1, 60),
           "model": p.get("model", "sonnet")}
    if out["model"] not in ("sonnet", "opus", "haiku"):
        raise ParamError("model must be sonnet, opus or haiku")
    if "untrusted" in p:  # third-party material the task works on; always wrapped as data
        out["untrusted"] = _str(p["untrusted"], "untrusted", maxlen=MAX_TEXT, minlen=0)
    return out


def _file_report(p):
    title = _str(p.get("title"), "title", maxlen=80, pattern=r"[\w·　-〿一-鿿＀-￯ ()&+,.\-—·]+")
    if title.strip(" .") != title.strip() or title.startswith("."):
        raise ParamError("title may not start or end with dots")
    return {"title": title.strip(), "markdown": _str(p.get("markdown"), "markdown", maxlen=500_000)}


SPECS = {
    "transcribe": (_transcribe, "video (YouTube https url, or an absolute local path on the Mac) -> Chinese study notes"),
    "obsidian_read": (_obsidian_read, "read a file from an Obsidian vault, or list a folder (path \"\" = the vault's top folder)"),
    "obsidian_write": (_obsidian_write, "write a .md/.txt/.canvas/.json file under the vault's Agents/ folder"),
    "claude_task": (_claude_task, "run Claude Code on the Mac in a fresh workdir (no Bash); returns summary + REPORT.md"),
    "file_report": (_file_report, "render markdown to PDF and file it in 研究报告 (TrueNAS) as 'NN title.pdf'"),
}


def validate(capability, params):
    """-> normalised params, or ParamError. Unknown keys are rejected so typos do not pass silently."""
    if capability not in SPECS:
        raise ParamError(f"unknown capability {capability!r}")
    if not isinstance(params, dict):
        raise ParamError("params must be an object")
    allowed = {"transcribe": {"url", "path"}, "obsidian_read": {"vault", "path", "max_bytes"},
               "obsidian_write": {"vault", "path", "content", "mode"},
               "claude_task": {"prompt", "untrusted", "timeout_min", "model"},
               "file_report": {"title", "markdown"}}[capability]
    extra = set(params) - allowed
    if extra:
        raise ParamError(f"unknown parameter(s): {', '.join(sorted(extra))}")
    return SPECS[capability][0](params)


def describe():
    return "\n".join(f"- {name}: {doc}" for name, (_, doc) in SPECS.items())
