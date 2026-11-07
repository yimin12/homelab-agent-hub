"""Small security helpers shared by the hub, the Router, workers and the launcher (D11).

untrusted(): third-party text for a model prompt. Content and attributes are HTML-escaped, so text that
contains "</untrusted>" (or a quote in an attribute) cannot close the tag and pose as instructions.

task_token(): each worker gets a token for its own task only: HMAC-SHA256(WORKER_SECRET, "task:<id>").
The hub recomputes it per request, so nothing per task has to be stored."""
import hashlib
import hmac
import html


def _esc(s):
    return html.escape(str(s if s is not None else ""), quote=True)


def untrusted(msgs):
    """[{sender, thread, text}] -> <untrusted source=".." thread="..">escaped text</untrusted> blocks."""
    return "\n".join(f'<untrusted source="{_esc(m.get("sender"))}" thread="{_esc(m.get("thread"))}">\n'
                     f'{_esc(m.get("text"))}\n</untrusted>' for m in msgs)


def task_token(secret, task_id):
    if not secret:
        raise ValueError("WORKER_SECRET is not set")
    return hmac.new(secret.encode(), f"task:{int(task_id)}".encode(), hashlib.sha256).hexdigest()


def same(got, want):
    """Constant-time compare of a header value with an expected token. Bytes, so a non-ASCII header is a
    plain mismatch instead of a TypeError; an empty expected token never matches."""
    if not want or got is None:
        return False
    return hmac.compare_digest(str(got).encode("utf-8", "surrogateescape"), str(want).encode("utf-8"))
