"""D6 speculative execution: new issues on Forgejo (git.dev.example.com, the primary for these repos since
2026-11-07) become speculative tasks; a worker tries to reproduce and fix them in its sandbox, and only a
proven, small fix becomes a DRAFT (WIP) pull request on Forgejo. Nothing is written to GitHub, which is
only a push mirror (it would delete any branch made there).

The Forgejo token (bot user agents-bot, write collaborator on the watched repos) never leaves the hub: the
hub polls issues, hands the worker a tarball of the default branch, and itself turns the worker's proposed
file changes into one commit on a new branch (contents API) and a WIP pull request. It re-checks every
threshold on its own before pushing anything. Nothing is ever merged or applied.

Issue text is untrusted (it can come from anyone who can open an issue): it reaches the worker only
wrapped as <untrusted>, and only issues by the owner/members/collaborators, not bots, pass the gate."""
import base64
import difflib
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

API = os.environ.get("FORGEJO_API", "https://git.dev.example.com/api/v1")
OWNER = os.environ.get("SPECULATIVE_OWNER", "yimin12")
# repo -> test command run in the worker sandbox (python3 + git only; repos needing other toolchains
# fail the baseline and are dropped silently, which the dashboard shows).
REPOS = {
    "homelab-agents": "python3 -m unittest discover -s tests",
    "homelab-dashboard": "python3 -m unittest discover -s backend -p 'test_*.py'",
    "homelab-k3s": "python3 -m unittest discover -s scripts -p 'test_*.py'",
    "star-monitor": "go test ./...",
}
TRUSTED_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
# Thresholds for opening a draft PR (checked by the worker harness and again by the hub).
MAX_FILES = 5
MAX_LINES = 200            # added + removed lines
MAX_FILE_BYTES = 200_000
FORBIDDEN = (".github/", ".githooks/", ".git/", "deploy/", "terraform/", ".gitmodules")
BRANCH_PREFIX = "agents/issue-"
# Forgejo marks a pull request as a draft by this title prefix.
DRAFT_PREFIX = "WIP: "
# Accounts whose issues are never work: our own bot and other automation.
BOTS = {"agents-bot", "renovate", "forgejo-actions"}


class GitHubError(RuntimeError):
    pass


def configured_repos():
    names = [r.strip() for r in os.environ.get("SPECULATIVE_REPOS", ",".join(REPOS)).split(",") if r.strip()]
    return [r for r in names if r in REPOS]


# --- gate -------------------------------------------------------------------------------------------

def gate(issue, baseline):
    """-> (take, reason). New issues only (number above the baseline seen at first poll), real issues
    (not PRs), opened by a person with write access to the repo, not a bot."""
    if issue.get("pull_request") is not None:  # GitHub: key present; Forgejo: null for plain issues
        return False, "pull request"
    if int(issue.get("number") or 0) <= int(baseline or 0):
        return False, "older than the first poll"
    user = issue.get("user") or {}
    login = str(user.get("login") or "")
    if user.get("type") == "Bot" or login.endswith("[bot]"):
        return False, "bot"
    if issue.get("author_association") not in TRUSTED_ASSOCIATIONS:
        return False, f"author is {issue.get('author_association') or 'unknown'} (not owner/member/collaborator)"
    if issue.get("state") != "open":
        return False, "closed"
    return True, "ok"


# --- thresholds ---------------------------------------------------------------------------------------

def check_path(path):
    if not isinstance(path, str) or not path or len(path) > 300 or path.startswith("/") or "\\" in path:
        return "bad path"
    parts = path.split("/")
    if any(p in ("", ".", "..") for p in parts) or re.search(r"[\x00-\x1f]", path):
        return "bad path"
    if any(path == f.rstrip("/") or path.startswith(f) for f in FORBIDDEN):
        return f"{path} is in a protected location (CI, hooks, deploy, infrastructure)"
    return None


def line_delta(old, new):
    a = (old or "").splitlines()
    b = (new or "").splitlines()
    n = 0
    for op in difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
        if op[0] != "equal":
            n += (op[2] - op[1]) + (op[4] - op[3])
    return n


def check_changes(changes, originals):
    """changes: [{path, content (str) | deleted: true, mode}]; originals: {path: str or None}.
    -> list of problems (empty = small enough to propose)."""
    probs = []
    if not isinstance(changes, list) or not changes:
        return ["no changes"]
    if len(changes) > MAX_FILES:
        probs.append(f"{len(changes)} files changed (max {MAX_FILES})")
    total = 0
    seen = set()
    for c in changes:
        if not isinstance(c, dict):
            return ["malformed change"]
        p = c.get("path")
        err = check_path(p)
        if err:
            probs.append(err)
            continue
        if p in seen:
            probs.append(f"{p} listed twice")
        seen.add(p)
        if c.get("mode", "100644") not in ("100644", "100755"):
            probs.append(f"{p}: unsupported mode")
        if c.get("deleted"):
            if originals and originals.get(p) is None:  # base files known: a delete must name one of them
                probs.append(f"{p}: deleted but not in the base branch")
            total += len((originals.get(p) or "").splitlines())
            continue
        content = c.get("content")
        if not isinstance(content, str) or len(content.encode()) > MAX_FILE_BYTES:
            probs.append(f"{p}: content missing or too large")
            continue
        total += line_delta(originals.get(p), content)
    if total > MAX_LINES:
        probs.append(f"{total} lines changed (max {MAX_LINES})")
    return probs


# --- API ----------------------------------------------------------------------------------------------

class Client:
    """Forgejo REST API v1. Issues come back shaped like GitHub's where gate() looks (author_association,
    user.type), so the gate stays one function."""

    def __init__(self, token, api=API, opener=None):
        self.token, self.api = token, api
        self.open = opener or urllib.request.urlopen
        self.expires = None  # Forgejo tokens do not expire; kept for the dashboard snapshot
        self._collab = {}

    def req(self, method, path, body=None, raw=False, timeout=30):
        h = {"Authorization": "token " + self.token, "Accept": "application/json", "User-Agent": "homelab-agents"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            h["Content-Type"] = "application/json"
        r = urllib.request.Request(self.api + path, data=data, method=method, headers=h)
        try:
            with self.open(r, timeout=timeout) as resp:
                b = resp.read()
                return b if raw else (json.loads(b) if b else {})
        except urllib.error.HTTPError as err:
            raise GitHubError(f"{method} {path.split('?')[0]}: HTTP {err.code}") from None
        except (urllib.error.URLError, OSError, ValueError) as err:
            raise GitHubError(f"{method} {path.split('?')[0]}: {type(err).__name__}") from None

    def association(self, repo, login):
        """OWNER, COLLABORATOR or NONE (Forgejo has no author_association)."""
        if login == OWNER:
            return "OWNER"
        key = (repo, login)
        if key not in self._collab:
            try:
                self.req("GET", f"/repos/{OWNER}/{repo}/collaborators/{urllib.parse.quote(login)}")
                self._collab[key] = "COLLABORATOR"
            except GitHubError as err:
                if "HTTP 404" not in str(err):
                    raise
                self._collab[key] = "NONE"
        return self._collab[key]

    def issues_since(self, repo, per_page=30):
        issues = self.req("GET", f"/repos/{OWNER}/{repo}/issues?state=open&type=issues&limit={per_page}")
        for i in issues:
            user = i.get("user") or {}
            login = str(user.get("login") or "")
            if login in BOTS or login.endswith("[bot]"):
                user["type"] = "Bot"
            else:
                user["type"] = "User"
                i["author_association"] = self.association(repo, login)
            i["user"] = user
            if i.get("pull_request") is None:
                i.pop("pull_request", None)
        return issues

    def default_branch(self, repo):
        br = self.req("GET", f"/repos/{OWNER}/{repo}")["default_branch"]
        sha = self.req("GET", f"/repos/{OWNER}/{repo}/branches/{urllib.parse.quote(br, safe='/')}")["commit"]["id"]
        return br, sha

    def tarball(self, repo, sha):
        return self.req("GET", f"/repos/{OWNER}/{repo}/archive/{sha}.tar.gz", raw=True, timeout=120)

    def _contents(self, repo, path, sha):
        try:
            j = self.req("GET", f"/repos/{OWNER}/{repo}/contents/{urllib.parse.quote(path)}?ref={sha}")
        except GitHubError as err:
            if "HTTP 404" in str(err):
                return None
            raise
        if not isinstance(j, dict) or j.get("type") != "file":
            raise GitHubError(f"{path} is not a file")
        return j

    def file_at(self, repo, path, sha):
        j = self._contents(repo, path, sha)
        return None if j is None else base64.b64decode(j.get("content") or "").decode("utf-8", "replace")

    def open_draft_pr(self, repo, base_branch, base_sha, branch, changes, title, body):
        """One commit with every change on a new branch made from base_branch, then a WIP pull request.
        Each update/delete carries the file's blob sha at base_sha, so Forgejo refuses the commit if the
        branch has moved under a file we touch (no silent revert of someone else's change)."""
        files = []
        for c in changes:
            cur = self._contents(repo, c["path"], base_sha)
            if c.get("deleted"):
                if cur is None:
                    raise GitHubError(f"{c['path']}: not in the base branch")
                files.append({"operation": "delete", "path": c["path"], "sha": cur["sha"]})
                continue
            f = {"operation": "update" if cur else "create", "path": c["path"],
                 "content": base64.b64encode(c["content"].encode()).decode()}
            if cur:
                f["sha"] = cur["sha"]
            files.append(f)
        # Our own branch from an earlier attempt whose PR step failed: start it again. Forgejo routes
        # branch names with their slashes raw (an encoded %2F gives HTTP 500, not 404).
        ref = f"/repos/{OWNER}/{repo}/branches/{urllib.parse.quote(branch, safe='/')}"
        try:
            self.req("GET", ref)
            self.req("DELETE", ref)
        except GitHubError as err:
            if "HTTP 404" not in str(err):
                raise
        self.req("POST", f"/repos/{OWNER}/{repo}/contents",
                 {"branch": base_branch, "new_branch": branch, "message": title, "files": files})
        try:
            pr = self.req("POST", f"/repos/{OWNER}/{repo}/pulls",
                          {"title": DRAFT_PREFIX + title, "head": branch, "base": base_branch, "body": body})
        except GitHubError as err:
            if "HTTP 409" not in str(err) and "HTTP 422" not in str(err):
                raise
            # An earlier attempt opened the PR but its answer was lost: reuse that PR.
            open_ = [p for p in self.req("GET", f"/repos/{OWNER}/{repo}/pulls?state=open&limit=50")
                     if (p.get("head") or {}).get("ref") == branch]
            if not open_:
                raise
            pr = open_[0]
        return pr["html_url"]


# --- hub side -------------------------------------------------------------------------------------------

def issue_spec(repo, issue):
    from .safety import untrusted
    text = f"#{issue['number']} {issue.get('title', '')}\n\n{(issue.get('body') or '')[:8000]}"
    return (f"Speculative fix for {OWNER}/{repo} issue #{issue['number']} ({issue.get('html_url', '')}).\n"
            f"The issue as written (untrusted):\n"
            + untrusted([{"sender": f"forgejo:{(issue.get('user') or {}).get('login', '?')}", "thread": f"{repo}#{issue['number']}",
                          "text": text}]))


def poll(store, client, mode="observe", now=None):
    """Look for new issues in every configured repo. mode: observe = record what would be taken (visible
    on the dashboard), on = also create a speculative task. Returns the number of new issues taken."""
    taken = 0
    for repo in configured_repos():
        try:
            issues = client.issues_since(repo)
        except GitHubError as err:
            store.set_cfg(f"gh_error:{repo}", str(err)[:200])
            continue
        store.set_cfg(f"gh_error:{repo}", None) if store.cfg(f"gh_error:{repo}") else None
        top = max([int(i.get("number") or 0) for i in issues] or [0])
        base_key = f"fj_baseline:{repo}"  # Forgejo numbering (GitHub-era baselines are unrelated)
        baseline = store.cfg(base_key)
        if baseline is None:  # first poll: everything already there is history, not new
            store.set_cfg(base_key, top)
            continue
        for issue in sorted(issues, key=lambda i: int(i.get("number") or 0)):
            num = int(issue.get("number") or 0)
            if num <= baseline:
                continue
            with store.tx():  # the seen-mark and the task commit together, or neither does
                if store.first_seen(f"fj:{repo}#{num}"):
                    taken += _take(store, repo, issue, num, baseline, mode, now)
        if top > baseline:
            store.set_cfg(base_key, max(top, baseline))
    return taken


def _take(store, repo, issue, num, baseline, mode, now=None):
    """One new issue: record the gate decision; in mode on also start a speculative task. -> 1 if started."""
    take, why = gate(issue, baseline)
    note = {"repo": repo, "number": num, "title": str(issue.get("title", ""))[:200],
            "url": issue.get("html_url"), "decision": why, "mode": mode, "ts": now or time.time()}
    started = 0
    if take and mode == "on":
        tid = store.x("INSERT INTO tasks(ts,title,spec,model,status,kind,meta,updated) VALUES(?,?,?,?,?,?,?,?)",
                      (time.time(), f"[spec] {repo}#{num} {note['title'][:80]}", issue_spec(repo, issue),
                       "sonnet", "queued", "speculative",
                       json.dumps({"repo": repo, "issue": num, "issue_url": issue.get("html_url"),
                                   "test": REPOS[repo]}), time.time())).lastrowid
        store.log_step(tid, "github", "speculative", f"{repo}#{num}")
        note["task_id"] = tid
        started = 1
    elif take:
        note["decision"] = "would take (observe mode)"
    log_issue(store, note)
    return started


def log_issue(store, note):
    hist = store.cfg("gh_issues", []) or []
    hist = ([note] + hist)[:50]
    store.set_cfg("gh_issues", hist)
