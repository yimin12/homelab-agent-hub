"""Model calls through the Claude Code CLI (`claude -p`). Auth comes from CLAUDE_CODE_OAUTH_TOKEN (the
user's subscription token, Secret agents/claude). CLAUDE_BIN can point at a stub for tests."""
import json
import os
import subprocess
import time

MODELS = {"router": "haiku", "watchdog": "haiku", "worker": "sonnet"}
BIN = os.environ.get("CLAUDE_BIN", "claude")


class FatalLLMError(RuntimeError):
    """Login, quota or rate problems: retrying will not help."""


def call(prompt, role="router", system="Be concise. Output only what is asked.", model=None, timeout=240,
         tools=False, cwd=None, resume=None):
    """One `claude -p` call. Router/watchdog calls get no tools at all; workers may use tools in their
    own workspace. Returns dict(text, ok, err, latency, tokens, cost, session)."""
    model = model or MODELS.get(role, "haiku")
    cmd = [BIN, "-p", prompt, "--model", model, "--output-format", "json", "--append-system-prompt", system]
    if not tools and not resume:
        cmd += ["--no-session-persistence"]  # router/watchdog calls are one-shot
    if tools:
        cmd += ["--dangerously-skip-permissions"]  # runs as a non-root user inside its own pod and workspace
    else:
        cmd += ["--tools", "", "--strict-mcp-config", "--disable-slash-commands"]
    if resume:
        cmd += ["--resume", resume]
    t0 = time.time()
    err, d = None, {}
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
        out = p.stdout.strip()
        try:
            d = json.loads(out.splitlines()[-1]) if out else {}
        except ValueError:
            err = (out + p.stderr)[-400:] or f"rc={p.returncode}"
        if not d and not err:
            err = (p.stderr or f"rc={p.returncode}")[-400:]
        if d.get("is_error"):
            err = str(d.get("result"))[:400]
    except subprocess.TimeoutExpired:
        err = "timeout"
    except FileNotFoundError:
        err = "claude CLI not found"
    lat = time.time() - t0
    if err:
        low = err.lower()
        if any(k in low for k in ("login", "credit", "usage limit", "quota", "rate limit", "unauthorized", "oauth")):
            raise FatalLLMError(err)
        return dict(text="", ok=False, err=err, latency=lat, tokens=0, cost=0, session=None)
    u = d.get("usage") or {}
    tokens = sum(int(u.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens",
                                               "cache_read_input_tokens", "output_tokens"))
    return dict(text=d.get("result", ""), ok=True, err=None, latency=lat, tokens=tokens,
                cost=float(d.get("total_cost_usd") or 0), session=d.get("session_id"))


def extract_json(text):
    """First JSON object or array in text, or None."""
    dec = json.JSONDecoder()
    for i, ch in enumerate(text or ""):
        if ch in "[{":
            try:
                return dec.raw_decode(text[i:])[0]
            except ValueError:
                continue
    return None
