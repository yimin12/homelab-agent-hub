"""context-api: the agent context index (develop.md 30). One process, standard-library HTTP.

Callers and their credentials:
  * host sync daemons (ctxsync/) and MCP clients on a host: `Authorization: Bearer HMAC-SHA256(SYNC_SECRET, "ctx-host:" + host)` (hex)
    plus `X-Ctx-Host: <host>`. They arrive through the internal gateway at context.dev.example.com, which
    routes only /api/sync/ and /mcp and sets X-Ctx-Via.
  * MCP: a host listed in CTX_MCP_FULL_READ (default mbp) reads every host's entries; any other host
    only its own and the cluster prompts. Text from a host other than the caller is wrapped as untrusted.
  * the dashboard backend (in-cluster): `X-Ctx-Token: ADMIN_TOKEN` on /api/admin/*. Anything carrying
    X-Ctx-Via is answered 404 there, so the admin API is unreachable from the gateway even with the token.

A host can only report its own files and only receive and settle its own ops (host comes from the token).
"""
import ast
import hashlib
import hmac
import http.server
import json
import os
import re
import socketserver
import sys
import threading
import time
import traceback
import urllib.parse

from . import advisor, mcp, model
from .store import MemStore, OpError, PgStore

SYNC_SECRET = os.environ.get("SYNC_SECRET", "")
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")
MCP_FULL_READ = {h.strip() for h in os.environ.get("CTX_MCP_FULL_READ", "mbp").split(",") if h.strip()}
HOST_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,30}$")
MAX_BODY = 8 * 1024 * 1024
PROMPTS_DIR = os.environ.get("CTX_PROMPTS_DIR", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "agents"))
STORE = None


def host_token(host, secret=None):
    return hmac.new((secret or SYNC_SECRET).encode(), f"ctx-host:{host}".encode(), hashlib.sha256).hexdigest()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, file=sys.stderr, flush=True)


def cluster_prompts(root=None):
    """System prompts of the deployed homelab-agents components (same commit as this image): module-level
    SYSTEM string constants, read with ast so nothing is imported or executed."""
    out, root = {}, root or PROMPTS_DIR
    if not os.path.isdir(root):
        return out
    for fn in sorted(os.listdir(root)):
        if not fn.endswith(".py"):
            continue
        try:
            tree = ast.parse(open(os.path.join(root, fn), encoding="utf-8").read())
        except (OSError, SyntaxError):
            continue
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "SYSTEM" for t in node.targets):
                try:
                    val = ast.literal_eval(node.value)
                except ValueError:
                    continue
                if isinstance(val, str):
                    out[f"homelab-agents/agents/{fn}"] = val
    return out


def index_cluster(store):
    prompts = cluster_prompts()
    entries = [{"path": p, "sha": model.sha(t), "bytes": len(t.encode())} for p, t in prompts.items()]
    for p in store.manifest("cluster", entries):
        store.upsert("cluster", p, prompts[p], kind="prompt", readonly=True)
    store.touch_host("cluster", {"source": "homelab-agents image", "files": len(prompts)})
    log(f"cluster prompts indexed: {len(prompts)}")


class Handler(http.server.BaseHTTPRequestHandler):
    server_version = "context-api"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def send(self, code, body=None, ctype="application/json"):
        raw = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode())
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n < 0 or n > MAX_BODY:
            raise ValueError("bad body length")
        raw = self.rfile.read(n) if n else b"{}"
        return json.loads(raw or b"{}")

    # -- auth ------------------------------------------------------------------------------------------------
    def sync_host(self):
        host = (self.headers.get("X-Ctx-Host") or "").strip()
        auth = self.headers.get("Authorization") or ""
        if not SYNC_SECRET or not HOST_RE.match(host) or host in ("cluster",) or not auth.startswith("Bearer "):
            return None
        return host if hmac.compare_digest(auth[7:].strip(), host_token(host)) else None

    def admin(self):
        if self.headers.get("X-Ctx-Via"):
            return False
        tok = self.headers.get("X-Ctx-Token") or ""
        return bool(ADMIN_TOKEN) and hmac.compare_digest(tok, ADMIN_TOKEN)

    # -- routing ---------------------------------------------------------------------------------------------
    def route(self, method):
        # Keep-alive only when no body can be left unread: chunked bodies are refused, and any request that
        # carries a body (or a length we do not accept) closes after the answer. Otherwise unread bytes would
        # be parsed as a next request without the gateway's X-Ctx-Via header (develop.md 24 has the same rule).
        if "Transfer-Encoding" in self.headers:
            self.close_connection = True
            return self.send(400, {"error": "transfer-encoding not supported"})
        lengths = self.headers.get_all("Content-Length") or []
        if method != "GET" or len(lengths) > 1 or (lengths and lengths[0].strip() != "0"):
            self.close_connection = True
        if len(lengths) > 1:
            return self.send(400, {"error": "bad body length"})
        u = urllib.parse.urlsplit(self.path)
        path, q = u.path, {k: v[-1] for k, v in urllib.parse.parse_qs(u.query).items()}
        try:
            if path == "/healthz" and method == "GET":
                return self.send(200, {"ok": True})
            if path == "/mcp":
                return self.mcp(method)
            if path.startswith("/api/sync/"):
                host = self.sync_host()
                if not host:
                    return self.send(401, {"error": "unauthorised"})
                return self.sync(method, path[len("/api/sync/"):], host)
            if path.startswith("/api/admin/"):
                if self.headers.get("X-Ctx-Via"):
                    return self.send(404, {"error": "not found"})
                if not self.admin():
                    return self.send(401, {"error": "unauthorised"})
                return self.admin_api(method, path[len("/api/admin/"):], q)
            return self.send(404, {"error": "not found"})
        except OpError as exc:
            return self.send(409, {"error": str(exc)})
        except (ValueError, KeyError, TypeError, AttributeError) as exc:  # malformed JSON shapes: the caller's fault
            return self.send(400, {"error": str(exc)[:200]})
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            return self.send(500, {"error": "internal error"})

    def do_GET(self):
        self.route("GET")

    def do_POST(self):
        self.route("POST")

    # -- sync ------------------------------------------------------------------------------------------------
    def sync(self, method, sub, host):
        if method != "POST":
            return self.send(405, {"error": "POST only"})
        b = self.body()
        if sub == "manifest":
            files = b.get("files")
            if not isinstance(files, list) or len(files) > 5000:
                raise ValueError("files must be a list (max 5000)")
            entries = []
            for f in files:
                if not model.safe_path(f.get("path")) or not re.fullmatch(r"[0-9a-f]{64}", str(f.get("sha", ""))):
                    continue  # the daemon and the server share model.py; anything else is ignored, not trusted
                entries.append({"path": f["path"], "sha": f["sha"], "bytes": int(f.get("bytes") or 0),
                                "mtime": float(f.get("mtime") or 0), "blocked": bool(f.get("blocked")),
                                "real": f["real"] if model.home_rel(f.get("real")) else None})
            need = STORE.manifest(host, entries)
            STORE.touch_host(host, {"files": len(entries), "version": str(b.get("version", ""))[:40]})
            ops = [{k: o[k] for k in ("id", "path", "kind", "action", "content", "base_sha")} for o in STORE.pending_ops(host)]
            return self.send(200, {"need": need, "ops": ops})
        if sub == "upload":
            n = 0
            for f in b.get("files") or []:
                p, text = f.get("path"), f.get("content")
                if not model.safe_path(p) or not isinstance(text, str) or len(text.encode()) > model.MAX_BYTES:
                    continue
                if model.looks_secret(text):  # the daemon should have blocked it; never store it either way
                    log(f"refused upload that looks like a credential: {host}:{p}")
                    continue
                STORE.upsert(host, p, text, mtime=float(f.get("mtime") or 0),
                             real=f["real"] if model.home_rel(f.get("real")) else None)
                n += 1
            return self.send(200, {"indexed": n})
        m = re.fullmatch(r"ops/(\d+)", sub)
        if m:
            ok = STORE.finish_op(host, int(m.group(1)), str(b.get("state")), str(b.get("result", "")))
            return self.send(200 if ok else 404, {"ok": ok})
        return self.send(404, {"error": "not found"})

    # -- admin (dashboard) -----------------------------------------------------------------------------------
    def admin_api(self, method, sub, q):
        if method == "GET" and sub == "items":
            return self.send(200, {"items": STORE.list_items(kind=q.get("kind"), host=q.get("host")), "kinds": model.KINDS})
        m = re.fullmatch(r"items/(\d+)", sub)
        if method == "GET" and m:
            it = STORE.get_item(int(m.group(1)))
            return self.send(200, it) if it else self.send(404, {"error": "not found"})
        if method == "GET" and sub == "search":
            query = (q.get("q") or "").strip()
            if not query:
                raise ValueError("q is required")
            return self.send(200, {"hits": STORE.search(query[:500], k=max(1, min(int(q.get("k") or 10), 50)),
                                                         kind=q.get("kind"), host=q.get("host"))})
        if method == "GET" and sub == "stats":
            return self.send(200, {"hosts": STORE.stats()})
        if method == "POST" and sub == "ask":
            return self.ask(self.body())
        m = re.fullmatch(r"items/(\d+)/ops", sub)
        if method == "POST" and m:
            b = self.body()
            op = STORE.create_op(int(m.group(1)), b.get("action"), b.get("content"), b.get("base_sha"),
                                 str(b.get("actor", ""))[:80])
            log(f"op {op['id']} {op['action']} {op['host']}:{op['path']} by {op['actor']}")
            return self.send(201, {k: op[k] for k in ("id", "action", "state", "host", "path")})
        m = re.fullmatch(r"ops/(\d+)/cancel", sub)
        if method == "POST" and m:
            actor = str(self.body().get("actor", ""))[:80]
            if not STORE.cancel_op(int(m.group(1)), actor):
                return self.send(409, {"error": "this edit is no longer waiting (already done or cancelled)"})
            return self.send(200, {"ok": True})
        return self.send(404, {"error": "not found"})

    def ask(self, b):
        """Skill advisor (ctxdb/advisor.py): which tool and skill fit a need. 503 with candidates when no model
        answered, 429 when two asks are already running."""
        question = b.get("question") if isinstance(b, dict) else None
        if not isinstance(question, str) or not 1 <= len(question.strip()) <= advisor.QUESTION_MAX:
            raise ValueError(f"question must be 1-{advisor.QUESTION_MAX} characters")
        if not advisor.SLOTS.acquire(timeout=5):
            return self.send(429, {"error": "two questions are already being answered; try again shortly"})
        try:
            return self.send(200, advisor.ask(STORE, question.strip(), str(b.get("actor", ""))[:80]))
        except advisor.AskUnavailable as exc:
            return self.send(503, {"error": "no model answered: " + exc.reason, "candidates": exc.candidates})
        finally:
            advisor.SLOTS.release()

    # -- MCP -------------------------------------------------------------------------------------------------
    def mcp(self, method):
        host = self.sync_host()
        if not (host or self.admin()):
            return self.send(401, {"error": "unauthorised"})
        # Which hosts' content this caller may read: hosts in CTX_MCP_FULL_READ (default mbp) read every
        # host; others (orca agents, which handle third-party text) read only their own files and the
        # cluster prompts. Content from another host comes back marked untrusted.
        caller = mcp.Caller(host or "admin", None if (not host or host in MCP_FULL_READ) else {host, "cluster"})
        if method != "POST":
            return self.send(405, {"error": "POST only (no SSE stream)"})
        msg = self.body()
        if isinstance(msg, list):
            out = [r for r in (mcp.handle(STORE, m, caller) for m in msg) if r is not None]
        else:
            out = mcp.handle(STORE, msg, caller)
        if out is None or out == []:
            return self.send(202)
        return self.send(200, out)


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_store():
    dsn = os.environ.get("DATABASE_URL")
    if os.environ.get("CTX_FAKE_EMBED") == "1":
        from .embed import HashEmbedder as E
        emb = E()
    else:
        from .embed import FastEmbedder
        emb = FastEmbedder()
    return PgStore(dsn, emb) if dsn else MemStore(emb)


def main():
    global STORE
    if not SYNC_SECRET or not ADMIN_TOKEN:
        sys.exit("SYNC_SECRET and ADMIN_TOKEN are required")
    STORE = make_store()
    threading.Thread(target=index_cluster, args=(STORE,), daemon=True).start()
    port = int(os.environ.get("PORT", "8080"))
    log(f"context-api on :{port} ({type(STORE).__name__})")
    Server(("", port), Handler).serve_forever()


if __name__ == "__main__":
    main()
