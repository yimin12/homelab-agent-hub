"""What counts as agent context, and how it is classified. Standard library only: the sync daemon on each
host (ctxsync/) imports this file too, so the host and the server agree on kinds and on which paths may be
written.

Paths are host-relative and start with "~/" (for example "~/.claude/skills/grill-me/SKILL.md"). The files
on each host are the master copy; the database is an index of them (user decision 2026-11-12).
"""
import hashlib
import re

# kind -> what it is. "resident" is the part Claude Code (or Codex) loads into every session without being
# asked; it is what makes context heavy, so the dashboard ranks by it.
KINDS = {
    "instructions": "CLAUDE.md / AGENTS.md: loaded in full into every session in its scope",
    "memory_index": "MEMORY.md: loaded into every session of its project (first 200 lines)",
    "memory": "one memory file: loaded only when recalled",
    "skill": "SKILL.md: only name + description are resident; the body loads when the skill runs",
    "agent": "subagent definition: only the description is resident",
    "prompt": "system prompt of a homelab-agents component (read-only here; change it through git)",
}

# Relative to ~ . Order matters: first match wins.
PATTERNS = [
    ("instructions", re.compile(r"^~/\.claude/CLAUDE\.md$")),
    ("instructions", re.compile(r"^~/(AGENTS|CLAUDE)\.md$")),
    ("instructions", re.compile(r"^~/\.codex/AGENTS\.md$")),
    ("agent", re.compile(r"^~/\.claude/agents/[^/]+\.md$")),
    ("skill", re.compile(r"^~/\.claude/skills/(?:[^/]+/){1,2}SKILL\.md$")),
    # Shared skill folder (npx skills; Codex reads it too) and Codex's own skills.
    ("skill", re.compile(r"^~/\.agents/skills/(?:[^/]+/){1,2}SKILL\.md$")),
    ("skill", re.compile(r"^~/\.codex/skills/(?:[^/]+/){1,2}SKILL\.md$")),
    # Skills that come with a Claude Code plugin: an installed one in the cache (marketplace/plugin/version),
    # or one synced from claude.ai (sync-id/plugin). Read-only, see READ_ONLY.
    ("skill", re.compile(r"^~/\.claude/plugins/cache/[^/]+/[^/]+/[^/]+/skills/[^/]+/SKILL\.md$")),
    ("skill", re.compile(r"^~/\.claude/plugins/synced/[^/]+/[^/]+/skills/[^/]+/SKILL\.md$")),
    ("memory_index", re.compile(r"^~/\.claude/projects/[^/]+/memory/MEMORY\.md$")),
    ("memory", re.compile(r"^~/\.claude/projects/[^/]+/memory/[^/]+\.md$")),
    # Project instruction files: <root>/<project>/CLAUDE.md, AGENTS.md, .claude/agents/*.md. Roots are
    # configured per host (CTX_PROJECT_ROOTS), so the pattern accepts any depth up to the file.
    ("instructions", re.compile(r"^~/(?:[^/.][^/]*/){1,4}(CLAUDE|AGENTS)\.md$")),
    ("agent", re.compile(r"^~/(?:[^/.][^/]*/){1,4}\.claude/agents/[^/]+\.md$")),
]

# Indexed but never written: a plugin owns its files and would put them back on its next update.
READ_ONLY = re.compile(r"^~/\.claude/plugins/")

MAX_BYTES = 256 * 1024
MEMORY_INDEX_LINES = 200

# Content that looks like a credential is never sent off the host: the file is listed as "blocked" with
# no content. Patterns are deliberately broad; a false positive only hides one file from the index.
SECRET_RE = re.compile(
    r"sk-ant-[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9]{32,}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}"
    r"|xox[abpr]-[A-Za-z0-9-]{20,}|xapp-[A-Za-z0-9-]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----"
    r"|eyJ[A-Za-z0-9_-]{20,}\.eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}"
    r"|hvs\.[A-Za-z0-9_-]{20,}|glpat-[A-Za-z0-9_-]{20,}|AIza[0-9A-Za-z_-]{35}"
    r"|tskey-[A-Za-z0-9-]{16,}|AGE-SECRET-KEY-1[0-9A-Z]{20,}|PVEAPIToken=\S+|xprv[0-9A-Za-z]{50,}"
    r"|(?i:(?:password|passwd|secret|api[_-]?key|token)\s*[:=]\s*['\"]?[A-Za-z0-9+/_\-]{16,})"
)


def classify(path):
    """Return the kind for a host-relative path, or None if it is not agent context."""
    for kind, rx in PATTERNS:
        if rx.match(path):
            return kind
    return None


def safe_path(path):
    """A path the index may name and the host may write: under ~, no traversal, a known kind."""
    if not (isinstance(path, str) and path.startswith("~/") and "\x00" not in path):
        return False
    segs = path[2:].split("/")
    return all(seg not in ("", ".", "..") for seg in segs) and classify(path) is not None


# Control characters and bidi controls: a host could make a path read differently from what it is.
UNSHOWABLE = re.compile("[\x00-\x1f\x7f\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]")


def home_rel(path):
    """Any plain "~/..." path (no traversal): where an indexed file really lives when it is reached through a
    link. Only shown and linked to, never written, so it need not be a known kind."""
    if not (isinstance(path, str) and path.startswith("~/") and len(path) <= 1024) or UNSHOWABLE.search(path):
        return False
    return all(seg not in ("", ".", "..") for seg in path[2:].split("/"))


def read_only(path):
    return isinstance(path, str) and bool(READ_ONLY.match(path))


def writable(path):
    """A path an op from the dashboard may change on the host."""
    return safe_path(path) and not read_only(path)


def plugin_of(path):
    """'obsidian' for ~/.claude/plugins/cache/<marketplace>/obsidian/<version>/..., 'engineering' for
    ~/.claude/plugins/synced/<id>/engineering~g2/...; None outside plugins."""
    parts = path.split("/")
    if len(parts) > 5 and parts[1:3] == [".claude", "plugins"] and parts[3] in ("cache", "synced"):
        return parts[5].split("~")[0]
    return None


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def looks_secret(text):
    return bool(SECRET_RE.search(text))


def estimate_tokens(text):
    """Rough Claude token count: about 4 ASCII characters per token, about 1 token per CJK/other character."""
    if not text:
        return 0
    ascii_n = sum(1 for c in text if ord(c) < 128)
    return int(ascii_n / 4 + (len(text) - ascii_n) * 1.0 + 0.5)


FM_RE = re.compile(r"\A---\s*\n(.*?)\n---\s*\n?", re.S)


def frontmatter(text):
    """Very small YAML-subset reader: top-level `key: value` lines (quotes stripped, folded `>`/`|` blocks
    joined). Enough for name/description in agents, skills and memory files."""
    m = FM_RE.match(text or "")
    if not m:
        return {}, text or ""
    out, key, block = {}, None, []
    for line in m.group(1).splitlines():
        km = re.match(r"^([A-Za-z_][\w-]*):\s*(.*)$", line)
        if km:
            if key and block:
                out[key] = " ".join(block).strip()
            key, val, block = km.group(1), km.group(2).strip(), []
            if val in (">", "|", ">-", "|-"):
                continue
            out[key] = val.strip("'\"")
            key = None if val else key
        elif key is not None and line.startswith((" ", "\t")):
            block.append(line.strip())
    if key and block:
        out[key] = " ".join(block).strip()
    return out, text[m.end():]


def scope_of(path):
    """'global' for user-level files, otherwise the project the file belongs to."""
    m = re.match(r"^~/\.claude/projects/([^/]+)/", path)
    if m:
        # Claude Code names the folder after the project path with every "/", "." and "-" turned into "-", so
        # it cannot be decoded back (".../demo-finance" and ".../mch/brain" look the same). Keep the key as it
        # is, without the home-directory prefix: "-Users-me-project-demo-finance" -> "project-demo-finance".
        return re.sub(r"^-(Users|home)-[^-]+-", "", m.group(1))[-60:] or "global"
    if re.match(r"^~/(\.claude/(CLAUDE\.md|agents/|skills/|plugins/)|AGENTS\.md$|CLAUDE\.md$|\.codex/|\.agents/)", path):
        return "global"
    parts = (path[2:] if path.startswith("~/") else path).split("/")
    return "/".join(parts[:-1]) if len(parts) > 1 else "global"


def describe(path, text, kind=None):
    """Name, description and resident token count for one file."""
    kind = kind or classify(path)
    fm, body = frontmatter(text)
    parts = path.split("/")
    if kind == "skill":
        default = parts[-2]
    elif kind in ("instructions", "memory_index"):
        default = "/".join(parts[-2:]) if len(parts) > 2 else parts[-1]
    else:
        default = parts[-1].rsplit(".", 1)[0]
    name = fm.get("name") or default
    plugin = plugin_of(path) if kind == "skill" else None
    if plugin and not name.startswith(plugin + ":"):
        name = f"{plugin}:{name}"  # how Claude Code names a plugin skill
    desc = fm.get("description", "")
    if not desc:
        for line in body.splitlines():
            s = line.strip().lstrip("#").strip()
            if s:
                desc = s
                break
    desc = desc[:500]
    if kind == "instructions":
        resident = estimate_tokens(text)
    elif kind == "memory_index":
        resident = estimate_tokens("\n".join(text.splitlines()[:MEMORY_INDEX_LINES]))
    elif kind in ("skill", "agent"):
        resident = estimate_tokens(f"{name}: {desc}") + 4
    else:
        resident = 0
    return {"kind": kind, "name": name[:200], "description": desc, "scope": scope_of(path),
            "tokens": estimate_tokens(text), "resident_tokens": resident}


def chunks(text, size=450, overlap=80):
    """Split on markdown headings, then pack paragraphs into chunks of about `size` characters. Small on
    purpose: the embedding model reads only its first 128 tokens of each chunk."""
    text = (text or "").strip()
    if not text:
        return []
    sections = re.split(r"(?m)^(?=#{1,4} )", text)
    out = []
    for sec in sections:
        sec = sec.strip()
        if not sec:
            continue
        if len(sec) <= size:
            out.append(sec)
            continue
        buf = ""
        for para in re.split(r"\n\s*\n", sec):
            while len(para) > size:  # one huge paragraph: hard split
                if buf:
                    out.append(buf)
                    buf = ""
                out.append(para[:size])
                para = para[size - overlap:]
            if len(buf) + len(para) + 2 > size and buf:
                out.append(buf)
                buf = buf[-overlap:] + "\n\n" + para if overlap else para
            else:
                buf = f"{buf}\n\n{para}" if buf else para
        if buf:
            out.append(buf)
    return out
