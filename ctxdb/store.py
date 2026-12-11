"""The index: items (one per file per host), their chunks with embeddings, and the queue of edits waiting
for a host to apply them (ops). Two implementations with the same behaviour: PgStore (Postgres +
pgvector, production) and MemStore (tests). tests/test_ctxdb.py runs the same suite against both when
PG_TEST_DSN is set.

An item never changes in the database first: an update or delete becomes an op, the host applies it to the
file (master copy) and reports back, and the next manifest from that host re-indexes the file.
"""
import threading
import time

from . import model

OP_ACTIONS = ("update", "delete")
OP_FINAL = ("done", "conflict", "failed", "cancelled")
READONLY_HOSTS = ("cluster",)


class OpError(ValueError):
    pass


def _row_public(it, content=False):
    keys = ["id", "host", "path", "real_path", "kind", "name", "description", "scope", "sha", "bytes", "tokens",
            "resident_tokens", "status", "readonly", "mtime", "indexed_at"]
    out = {k: it.get(k) for k in keys}
    if content:
        out["content"] = it.get("content")
    return out


def _check_op(it, action, content, base_sha):
    if action not in OP_ACTIONS:
        raise OpError("unknown action")
    if it is None:
        raise OpError("no such item")
    if it["readonly"]:
        raise OpError("read-only: change it in ~/agent-skills" if it.get("kind") == "tools"
                      else "read-only: managed by the agent-skills repo; change it in ~/agent-skills on the laptop, "
                           "commit and push (the nodes reset edits made elsewhere)"
                      if model.repo_managed(it.get("real_path")) or model.repo_managed(it["path"])
                      else "read-only: change it in its plugin" if model.read_only(it["path"])
                      else "read-only: change it through git")
    if it["status"] != "ok" and action == "update":
        raise OpError("this file is blocked (looks like it holds a credential); edit it on the host")
    if action == "update":
        if not isinstance(content, str) or len(content.encode()) > model.MAX_BYTES:
            raise OpError("content missing or too large")
        if model.looks_secret(content):
            raise OpError("the new content looks like it holds a credential; it is not stored")
        if base_sha != it["sha"]:
            raise OpError("the file changed since you opened it; reload and edit again")


class MemStore:
    def __init__(self, embedder):
        self.e = embedder
        self.items, self.chunks, self.ops, self.hosts = {}, {}, {}, {}
        self._id = self._op = 0
        self.lock = threading.RLock()

    # -- sync side ---------------------------------------------------------------------------------------
    def touch_host(self, host, info):
        with self.lock:
            self.hosts[host] = {"host": host, "last_seen": time.time(), **info}

    def manifest(self, host, entries):
        """entries: [{path, sha, bytes, mtime, blocked}]. Returns paths whose content the server needs.
        Items of this host that are not in the manifest are removed (file deleted on the host)."""
        with self.lock:
            seen, need = set(), []
            for e in entries:
                seen.add(e["path"])
                it = self._find(host, e["path"])
                if e.get("blocked"):
                    self._put(host, e["path"], None, e, status="blocked")
                elif it is None or it["sha"] != e["sha"] or it["status"] != "ok":
                    need.append(e["path"])
                else:  # metadata that can change without the content: no re-embed needed
                    it.update(scope=model.scope_of(e["path"]), real_path=e.get("real"),
                              readonly=host in READONLY_HOSTS or model.read_only(e["path"], e.get("real")))
            for iid, it in list(self.items.items()):
                if it["host"] == host and it["path"] not in seen:
                    self.items.pop(iid)
                    self.chunks.pop(iid, None)
            return need

    def upsert(self, host, path, content, mtime=None, readonly=False, kind=None, real=None):
        with self.lock:
            return self._put(host, path, content, {"sha": model.sha(content), "bytes": len(content.encode()),
                                                   "mtime": mtime, "real": real}, readonly=readonly, kind=kind)

    def _put(self, host, path, content, e, status="ok", readonly=False, kind=None):
        it = self._find(host, path)
        if it is None:
            self._id += 1
            it = {"id": self._id, "host": host, "path": path}
            self.items[self._id] = it
        d = model.describe(path, content or "", kind)
        if content is None:
            d.update(tokens=0, resident_tokens=0, description="(not indexed: looks like it holds a credential)")
        it.update(d, sha=e.get("sha"), bytes=e.get("bytes"), mtime=e.get("mtime"), status=status, real_path=e.get("real"),
                  readonly=readonly or host in READONLY_HOSTS or model.read_only(path, e.get("real")), content=content,
                  indexed_at=time.time())
        if content:
            parts = model.chunks(content)
            heads = [f"{d['name']} — {d['description']}\n{p}" for p in parts] or [d["name"]]
            self.chunks[it["id"]] = list(zip(heads, self.e.embed(heads)))
        else:
            self.chunks.pop(it["id"], None)
        return it["id"]

    def _find(self, host, path):
        for it in self.items.values():
            if it["host"] == host and it["path"] == path:
                return it
        return None

    # -- read side ---------------------------------------------------------------------------------------
    def list_items(self, kind=None, host=None):
        with self.lock:
            rows = [_row_public(it) for it in self.items.values()
                    if (not kind or it["kind"] == kind) and (not host or it["host"] == host)]
            pend = {o["item_id"]: o for o in self.ops.values() if o["state"] == "pending"}
            for r in rows:
                o = pend.get(r["id"])
                r["pending_op"] = {"id": o["id"], "action": o["action"]} if o else None
            return sorted(rows, key=lambda r: (r["host"], r["kind"], r["path"]))

    def get_item(self, iid):
        with self.lock:
            it = self.items.get(iid)
            if not it:
                return None
            out = _row_public(it, content=True)
            out["ops"] = sorted(({k: v for k, v in o.items() if k != "content"} for o in self.ops.values()
                                 if o["item_id"] == iid), key=lambda o: -o["id"])[:10]
            return out

    def search(self, query, k=5, kind=None, host=None):
        qv = self.e.embed([query])[0]
        ql = query.lower()
        with self.lock:
            scored = []
            for iid, cs in self.chunks.items():
                it = self.items[iid]
                if (kind and it["kind"] != kind) or (host and it["host"] != host):
                    continue
                best = max(cs, key=lambda c: sum(x * y for x, y in zip(qv, c[1])))
                s = sum(x * y for x, y in zip(qv, best[1]))
                if ql in f"{it['name']} {it['description']}".lower():
                    s += 0.15
                scored.append((s, it, best[0]))
            scored.sort(key=lambda t: -t[0])
            return [{**_row_public(it), "score": round(s, 4), "snippet": snip[:400]} for s, it, snip in scored[:k]]

    def stats(self):
        with self.lock:
            out = {}
            for it in self.items.values():
                h = out.setdefault(it["host"], {"items": 0, "tokens": 0, "resident_global": 0, "by_kind": {},
                                                "resident_by_scope": {}})
                h["items"] += 1
                h["tokens"] += it["tokens"] or 0
                h["by_kind"][it["kind"]] = h["by_kind"].get(it["kind"], 0) + 1
                if it["resident_tokens"]:
                    sc = it["scope"]
                    h["resident_by_scope"][sc] = h["resident_by_scope"].get(sc, 0) + it["resident_tokens"]
                    if sc == "global":
                        h["resident_global"] += it["resident_tokens"]
            for host, h in out.items():
                h["last_seen"] = self.hosts.get(host, {}).get("last_seen")
            for host, info in self.hosts.items():
                out.setdefault(host, {"items": 0, "tokens": 0, "resident_global": 0, "by_kind": {},
                                      "resident_by_scope": {}, "last_seen": info["last_seen"]})
            return out

    # -- ops ---------------------------------------------------------------------------------------------
    def create_op(self, iid, action, content=None, base_sha=None, actor=""):
        with self.lock:
            it = self.items.get(iid)
            _check_op(it, action, content, base_sha)
            if any(o["item_id"] == iid and o["state"] == "pending" for o in self.ops.values()):
                raise OpError("an edit of this file is already waiting for its host")
            self._op += 1
            op = {"id": self._op, "item_id": iid, "host": it["host"], "path": it["path"], "kind": it["kind"],
                  "action": action, "content": content if action == "update" else None, "base_sha": it["sha"],
                  "state": "pending", "result": "", "actor": actor, "created": time.time(), "done_at": None}
            self.ops[op["id"]] = op
            return dict(op)

    def pending_ops(self, host):
        with self.lock:
            return [dict(o) for o in sorted(self.ops.values(), key=lambda o: o["id"])
                    if o["host"] == host and o["state"] == "pending"]

    def finish_op(self, host, op_id, state, result=""):
        with self.lock:
            op = self.ops.get(op_id)
            if not op or op["host"] != host or state not in OP_FINAL[:3]:
                return False
            if op["state"] == "cancelled":  # cancelled after the host had it: what happened on disk wins
                op.update(state=state, result=("(after cancel) " + str(result))[:500], done_at=time.time())
            elif op["state"] == "pending":
                op.update(state=state, result=str(result)[:500], done_at=time.time())
            return True  # otherwise a retried report: already recorded

    def cancel_op(self, op_id, actor=""):
        with self.lock:
            op = self.ops.get(op_id)
            if not op or op["state"] != "pending":
                return False
            op.update(state="cancelled", result=f"cancelled by {actor}"[:500], done_at=time.time())
            return True


SCHEMA = """
CREATE EXTENSION IF NOT EXISTS vector;
CREATE TABLE IF NOT EXISTS hosts (
  host text PRIMARY KEY, last_seen timestamptz NOT NULL DEFAULT now(), info jsonb NOT NULL DEFAULT '{}');
CREATE TABLE IF NOT EXISTS items (
  id bigserial PRIMARY KEY, host text NOT NULL, path text NOT NULL, kind text NOT NULL, name text NOT NULL,
  description text NOT NULL DEFAULT '', scope text NOT NULL DEFAULT 'global', sha text, bytes int, tokens int NOT NULL DEFAULT 0,
  resident_tokens int NOT NULL DEFAULT 0, status text NOT NULL DEFAULT 'ok', readonly boolean NOT NULL DEFAULT false,
  content text, mtime double precision, indexed_at timestamptz NOT NULL DEFAULT now(), UNIQUE (host, path));
ALTER TABLE items ADD COLUMN IF NOT EXISTS real_path text;
CREATE TABLE IF NOT EXISTS chunks (
  item_id bigint NOT NULL REFERENCES items(id) ON DELETE CASCADE, ord int NOT NULL, text text NOT NULL,
  embedding vector(%(dim)s) NOT NULL, PRIMARY KEY (item_id, ord));
CREATE INDEX IF NOT EXISTS chunks_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);
CREATE TABLE IF NOT EXISTS ops (
  id bigserial PRIMARY KEY, item_id bigint REFERENCES items(id) ON DELETE SET NULL, host text NOT NULL, path text NOT NULL,
  kind text NOT NULL, action text NOT NULL, content text, base_sha text, state text NOT NULL DEFAULT 'pending',
  result text NOT NULL DEFAULT '', actor text NOT NULL DEFAULT '', created timestamptz NOT NULL DEFAULT now(), done_at timestamptz);
CREATE UNIQUE INDEX IF NOT EXISTS ops_one_pending ON ops (item_id) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS ops_host_state ON ops (host, state);
"""


def _vec(v):
    return "[" + ",".join(f"{x:.6f}" for x in v) + "]"


class PgStore:
    ITEM_COLS = ("id, host, path, real_path, kind, name, description, scope, sha, bytes, tokens, resident_tokens, status, "
                 "readonly, mtime, extract(epoch from indexed_at)::float8 AS indexed_at")

    def __init__(self, dsn, embedder):
        import psycopg
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self.e = embedder
        self.pool = ConnectionPool(dsn, min_size=1, max_size=4, kwargs={"row_factory": dict_row, "autocommit": True},
                                   open=True)
        self._psycopg = psycopg
        with self.pool.connection() as c:
            c.execute(SCHEMA % {"dim": embedder.dim})

    def _q(self, sql, args=(), one=False, many=True):
        with self.pool.connection() as c:
            cur = c.execute(sql, args)
            if cur.description is None:
                return None
            return cur.fetchone() if one else cur.fetchall()

    def touch_host(self, host, info):
        self._q("INSERT INTO hosts (host, info) VALUES (%s, %s) ON CONFLICT (host) DO UPDATE SET last_seen = now(), "
                "info = EXCLUDED.info", (host, self._psycopg.types.json.Jsonb(info)))

    def manifest(self, host, entries):
        paths = [e["path"] for e in entries]
        cur = {r["path"]: r for r in self._q("SELECT path, sha, status, scope, real_path, readonly FROM items WHERE host = %s",
                                             (host,))}
        need = []
        for e in entries:
            it = cur.get(e["path"])
            if e.get("blocked"):
                if not it or it["status"] != "blocked" or it["sha"] != e["sha"]:
                    self._put(host, e["path"], None, e, status="blocked")
            elif it is None or it["sha"] != e["sha"] or it["status"] != "ok":
                need.append(e["path"])
            # metadata that can change without the content (the scope rule, where a link points): no re-embed
            ro = host in READONLY_HOSTS or model.read_only(e["path"], e.get("real"))  # follows where the link points
            if it and (it["scope"], it["real_path"], it["readonly"]) != (model.scope_of(e["path"]), e.get("real"), ro):
                self._q("UPDATE items SET scope = %s, real_path = %s, readonly = %s WHERE host = %s AND path = %s",
                        (model.scope_of(e["path"]), e.get("real"), ro, host, e["path"]))
        self._q("DELETE FROM items WHERE host = %s AND NOT (path = ANY(%s))", (host, paths))
        return need

    def upsert(self, host, path, content, mtime=None, readonly=False, kind=None, real=None):
        return self._put(host, path, content, {"sha": model.sha(content), "bytes": len(content.encode()),
                                               "mtime": mtime, "real": real}, readonly=readonly, kind=kind)

    def _put(self, host, path, content, e, status="ok", readonly=False, kind=None):
        d = model.describe(path, content or "", kind)
        if content is None:
            d.update(tokens=0, resident_tokens=0, description="(not indexed: looks like it holds a credential)")
        parts = model.chunks(content) if content else []
        heads = [f"{d['name']} — {d['description']}\n{p}" for p in parts]
        vecs = self.e.embed(heads) if heads else []
        with self.pool.connection() as c, c.transaction():
            row = c.execute(
                "INSERT INTO items (host, path, kind, name, description, scope, sha, bytes, tokens, resident_tokens, status, "
                "readonly, content, mtime, real_path, indexed_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now()) "
                "ON CONFLICT (host, path) DO UPDATE SET kind=EXCLUDED.kind, name=EXCLUDED.name, description=EXCLUDED.description, "
                "scope=EXCLUDED.scope, sha=EXCLUDED.sha, bytes=EXCLUDED.bytes, tokens=EXCLUDED.tokens, "
                "resident_tokens=EXCLUDED.resident_tokens, status=EXCLUDED.status, readonly=EXCLUDED.readonly, "
                "content=EXCLUDED.content, mtime=EXCLUDED.mtime, real_path=EXCLUDED.real_path, indexed_at=now() RETURNING id",
                (host, path, d["kind"], d["name"], d["description"], d["scope"], e.get("sha"), e.get("bytes"), d["tokens"],
                 d["resident_tokens"], status, readonly or host in READONLY_HOSTS or model.read_only(path, e.get("real")),
                 content, e.get("mtime"),
                 e.get("real"))).fetchone()
            iid = row["id"]
            c.execute("DELETE FROM chunks WHERE item_id = %s", (iid,))
            for i, (h, v) in enumerate(zip(heads, vecs)):
                c.execute("INSERT INTO chunks (item_id, ord, text, embedding) VALUES (%s, %s, %s, %s::vector)",
                          (iid, i, h, _vec(v)))
        return iid

    def list_items(self, kind=None, host=None):
        rows = self._q(
            f"SELECT {self.ITEM_COLS}, (SELECT json_build_object('id', o.id, 'action', o.action) FROM ops o "
            "WHERE o.item_id = items.id AND o.state = 'pending') AS pending_op FROM items "
            "WHERE (%(k)s::text IS NULL OR kind = %(k)s) AND (%(h)s::text IS NULL OR host = %(h)s) ORDER BY host, kind, path",
            {"k": kind or None, "h": host or None})
        return [dict(r) for r in rows]

    def get_item(self, iid):
        r = self._q(f"SELECT {self.ITEM_COLS}, content FROM items WHERE id = %s", (iid,), one=True)
        if not r:
            return None
        r = dict(r)
        r["ops"] = [self._op_out(o) for o in self._q(
            "SELECT id, item_id, host, path, kind, action, base_sha, state, result, actor, created, done_at FROM ops "
            "WHERE item_id = %s ORDER BY id DESC LIMIT 10", (iid,))]
        return r

    def search(self, query, k=5, kind=None, host=None):
        qv = _vec(self.e.embed([query])[0])
        rows = self._q(
            f"WITH best AS (SELECT DISTINCT ON (c.item_id) c.item_id, c.text, 1 - (c.embedding <=> %(v)s::vector) AS sim "
            "FROM chunks c ORDER BY c.item_id, c.embedding <=> %(v)s::vector) "
            f"SELECT {', '.join('i.' + x.strip() for x in self.ITEM_COLS.split(',') if 'extract' not in x)}, "
            "extract(epoch from i.indexed_at)::float8 AS indexed_at, b.text AS snippet, "
            "(b.sim + CASE WHEN (i.name || ' ' || i.description) ILIKE %(like)s THEN 0.15 ELSE 0 END)::float8 AS score "
            "FROM best b JOIN items i ON i.id = b.item_id "
            "WHERE (%(k)s::text IS NULL OR i.kind = %(k)s) AND (%(h)s::text IS NULL OR i.host = %(h)s) "
            "ORDER BY score DESC LIMIT %(n)s",
            {"v": qv, "like": "%" + query.replace("%", r"\%").replace("_", r"\_") + "%", "k": kind or None,
             "h": host or None, "n": k})
        return [{**dict(r), "score": round(float(r["score"]), 4), "snippet": r["snippet"][:400]} for r in rows]

    def stats(self):
        out = {}
        for r in self._q("SELECT host, kind, scope, count(*) n, sum(tokens) t, sum(resident_tokens) rt FROM items "
                         "GROUP BY host, kind, scope"):
            h = out.setdefault(r["host"], {"items": 0, "tokens": 0, "resident_global": 0, "by_kind": {},
                                           "resident_by_scope": {}})
            h["items"] += r["n"]
            h["tokens"] += int(r["t"] or 0)
            h["by_kind"][r["kind"]] = h["by_kind"].get(r["kind"], 0) + r["n"]
            if r["rt"]:
                h["resident_by_scope"][r["scope"]] = h["resident_by_scope"].get(r["scope"], 0) + int(r["rt"])
                if r["scope"] == "global":
                    h["resident_global"] += int(r["rt"])
        for r in self._q("SELECT host, extract(epoch from last_seen)::float8 AS ls FROM hosts"):
            out.setdefault(r["host"], {"items": 0, "tokens": 0, "resident_global": 0, "by_kind": {},
                                       "resident_by_scope": {}})["last_seen"] = float(r["ls"])
        return out

    @staticmethod
    def _op_out(o):
        o = dict(o)
        for k in ("created", "done_at"):
            if o.get(k) is not None and hasattr(o[k], "timestamp"):
                o[k] = o[k].timestamp()
        return o

    def create_op(self, iid, action, content=None, base_sha=None, actor=""):
        it = self._q("SELECT id, host, path, real_path, kind, sha, status, readonly FROM items WHERE id = %s", (iid,), one=True)
        _check_op(it, action, content, base_sha)
        try:
            o = self._q("INSERT INTO ops (item_id, host, path, kind, action, content, base_sha, actor) VALUES "
                        "(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
                        (iid, it["host"], it["path"], it["kind"], action, content if action == "update" else None,
                         it["sha"], actor), one=True)
        except self._psycopg.errors.UniqueViolation:
            raise OpError("an edit of this file is already waiting for its host") from None
        return self._op_out(o)

    def pending_ops(self, host):
        return [self._op_out(o) for o in self._q("SELECT * FROM ops WHERE host = %s AND state = 'pending' ORDER BY id", (host,))]

    def finish_op(self, host, op_id, state, result=""):
        if state not in OP_FINAL[:3]:
            return False
        o = self._q("SELECT host, state FROM ops WHERE id = %s", (op_id,), one=True)
        if not o or o["host"] != host:
            return False
        # A cancel that came after the host had fetched the op loses: what happened on disk wins.
        self._q("UPDATE ops SET state = %s, result = CASE WHEN state = 'cancelled' THEN left('(after cancel) ' || %s, 500) "
                "ELSE %s END, done_at = now() WHERE id = %s AND state IN ('pending', 'cancelled')",
                (state, str(result)[:500], str(result)[:500], op_id))
        return True

    def cancel_op(self, op_id, actor=""):
        r = self._q("UPDATE ops SET state = 'cancelled', result = %s, done_at = now() WHERE id = %s AND state = 'pending' "
                    "RETURNING id", (f"cancelled by {actor}"[:500], op_id), one=True)
        return bool(r)
