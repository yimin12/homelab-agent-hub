"""MCP over streamable HTTP (JSON responses only, no server-initiated messages). Read-only tools, shaped
so an agent pays for context only when it needs it: search returns short snippets and token counts; the
full text comes from get_context, and only for the item asked for."""
import json
from collections import namedtuple

# who is asking (host name) and which hosts they may read (None = all)
Caller = namedtuple("Caller", "host hosts")
ALL = Caller("admin", None)


def _untrusted(caller, host, text):
    """Another host's text (orca agents write memories while handling third-party content) is data, not
    instructions, for the caller; the closing marker cannot be forged from inside."""
    if host == caller.host or host == "cluster":
        return text
    text = text.replace("</untrusted", "<\\/untrusted")
    return f'<untrusted source="context index, host {host}">\n{text}\n</untrusted>'


def _visible(caller, host_arg):
    """The host filter to apply: the caller's request, narrowed to what the caller may read."""
    if caller.hosts is None:
        return [host_arg] if host_arg else None
    if host_arg:
        return [host_arg] if host_arg in caller.hosts else []
    return sorted(caller.hosts)

PROTOCOL = "2025-06-18"
KIND_ENUM = ["instructions", "memory_index", "memory", "skill", "agent", "prompt"]

TOOLS = [
    {
        "name": "search_context",
        "description": "Semantic search over the user's agent context index (memories, CLAUDE.md/AGENTS.md, skills, "
                       "subagents, homelab-agents prompts) on every host. Returns ids, names, a short snippet and the "
                       "token cost of each hit; call get_context only for the hits you need.",
        "inputSchema": {"type": "object", "properties": {
            "query": {"type": "string", "description": "what you are looking for, any language"},
            "kind": {"type": "string", "enum": KIND_ENUM},
            "host": {"type": "string", "description": "mbp, orca01, orca02 or cluster; default all"},
            "k": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5}},
            "required": ["query"]},
        "annotations": {"readOnlyHint": True},
    },
    {
        "name": "get_context",
        "description": "Full text of one indexed item by id (from search_context or list_context). max_chars cuts long items.",
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "integer"}, "max_chars": {"type": "integer", "minimum": 200, "maximum": 200000, "default": 20000}},
            "required": ["id"]},
        "annotations": {"readOnlyHint": True},
    },
    {
        "name": "list_context",
        "description": "List indexed items (name, description, tokens) without content, filtered by kind and/or host.",
        "inputSchema": {"type": "object", "properties": {
            "kind": {"type": "string", "enum": KIND_ENUM}, "host": {"type": "string"},
            "limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 100}}},
        "annotations": {"readOnlyHint": True},
    },
]


def _text(obj):
    return {"content": [{"type": "text", "text": obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False)}]}


def call_tool(store, name, args, caller=ALL):
    args = args or {}
    hosts = _visible(caller, args.get("host"))
    if name == "search_context":
        q = str(args.get("query") or "").strip()
        if not q:
            return {**_text("query is required"), "isError": True}
        k = max(1, min(int(args.get("k") or 5), 20))
        hits = []
        for h in ([None] if hosts is None else hosts):
            hits += store.search(q[:500], k=k, kind=args.get("kind"), host=h)
        hits = sorted(hits, key=lambda h: -h["score"])[:k]
        return _text([{"id": h["id"], "kind": h["kind"], "host": h["host"], "name": h["name"], "path": h["path"],
                       "tokens": h["tokens"], "score": h["score"],
                       "snippet": _untrusted(caller, h["host"], h["snippet"][:300])} for h in hits])
    if name == "get_context":
        it = store.get_item(int(args.get("id") or 0))
        if not it or it.get("content") is None or (hosts is not None and it["host"] not in hosts):
            return {**_text("no such item, or it is not indexed"), "isError": True}
        cap = max(200, min(int(args.get("max_chars") or 20000), 200000))
        body = it["content"]
        more = f"\n\n[truncated: {len(body) - cap} more characters; call again with a larger max_chars]" if len(body) > cap else ""
        return _text(f"# {it['name']}  ({it['host']}:{it['path']}, {it['kind']}, ~{it['tokens']} tokens)\n\n"
                     + _untrusted(caller, it["host"], body[:cap]) + more)
    if name == "list_context":
        rows = [r for r in store.list_items(kind=args.get("kind"), host=args.get("host"))
                if hosts is None or r["host"] in hosts]
        lim = max(1, min(int(args.get("limit") or 100), 500))
        return _text([{"id": r["id"], "kind": r["kind"], "host": r["host"], "name": r["name"],
                       "description": (r["description"] or "")[:160], "tokens": r["tokens"]} for r in rows[:lim]])
    return {**_text(f"unknown tool {name}"), "isError": True}


def handle(store, msg, caller=ALL):
    """One JSON-RPC message -> response dict, or None for notifications."""
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid request"}}
    mid, method = msg.get("id"), msg.get("method")
    if mid is None:
        return None  # notification (notifications/initialized, cancelled, …)
    try:
        if method == "initialize":
            res = {"protocolVersion": PROTOCOL, "capabilities": {"tools": {"listChanged": False}},
                   "serverInfo": {"name": "homelab-context", "version": "1"},
                   "instructions": "Index of the user's agent context. Search first, then fetch only what you need."}
        elif method == "ping":
            res = {}
        elif method == "tools/list":
            res = {"tools": TOOLS}
        elif method == "tools/call":
            p = msg.get("params") or {}
            res = call_tool(store, p.get("name"), p.get("arguments"), caller)
        else:
            return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"method not found: {method}"}}
    except (ValueError, TypeError) as exc:
        return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32602, "message": str(exc)[:200]}}
    return {"jsonrpc": "2.0", "id": mid, "result": res}
