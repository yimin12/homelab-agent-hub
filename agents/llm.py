"""Model calls through the Claude Code CLI (`claude -p`). Auth comes from CLAUDE_CODE_OAUTH_TOKEN (the
user's subscription token, Secret agents/claude). CLAUDE_BIN can point at a stub for tests.

Simple fixed-label calls can go to the local model first (`local`): Ollama on ubuntu-5090, set by
OLLAMA_URL. The caller falls back to `call` when it returns None (unset, unreachable, bad output)."""
import json
import os
import subprocess
import sys
import time
import urllib.request

MODELS = {"router": "haiku", "watchdog": "haiku", "worker": "sonnet", "doctor": "sonnet"}
BIN = os.environ.get("CLAUDE_BIN", "claude")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "").rstrip("/")
LOCAL_MODEL = os.environ.get("LOCAL_MODEL", "qwen3.5")


class FatalLLMError(RuntimeError):
    """Login, quota or rate problems: retrying will not help."""


FATAL_STATUS = {401, 402, 403, 429}  # auth, billing, permission, rate/usage limit
# Only used when the CLI gives no HTTP status (older versions, errors before the API call). Whole
# phrases the CLI prints for these cases, not single words that ordinary errors may contain.
FATAL_PHRASES = ("invalid api key", "please run /login", "failed to authenticate", "oauth token has expired",
                 "usage limit reached", "credit balance is too low")


def is_fatal(d, err):
    """Retrying will not help: decided by the CLI's structured api_error_status when present."""
    status = d.get("api_error_status") if isinstance(d, dict) else None
    if isinstance(status, int):
        return status in FATAL_STATUS
    return bool(err) and any(k in err.lower() for k in FATAL_PHRASES)


def call(prompt, role="router", system="Be concise. Output only what is asked.", model=None, timeout=240,
         tools=False, cwd=None, resume=None):
    """One `claude -p` call. Router/watchdog calls get no tools at all; workers may use tools in their
    own workspace. Returns dict(text, ok, err, latency, tokens, cost, session)."""
    model = model or MODELS.get(role, "haiku")
    # The prompt goes on stdin: argv is limited (128 KiB per argument on Linux) and long specs or
    # follow-ups would fail with E2BIG.
    cmd = [BIN, "-p", "--model", model, "--output-format", "json", "--append-system-prompt", system]
    if not tools and not resume:
        cmd += ["--no-session-persistence"]  # router/watchdog calls are one-shot
    if tools:
        cmd += ["--dangerously-skip-permissions"]  # runs as a non-root user inside its own pod and workspace
    else:
        cmd += ["--tools", "", "--strict-mcp-config", "--disable-slash-commands"]
    if resume:
        cmd += ["--resume", resume]
    t0 = time.time()
    err, d, fatal = None, {}, False
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout, input=prompt)
        out = p.stdout.strip()
        try:
            d = json.loads(out.splitlines()[-1]) if out else {}
            if not isinstance(d, dict):  # valid JSON but not the result object: no usable answer
                err, d = f"unexpected CLI output: {out[-200:]}", {}
        except ValueError:
            err = (out + p.stderr)[-400:] or f"rc={p.returncode}"
        if not d and not err:
            err = (p.stderr or f"rc={p.returncode}")[-400:]
        if d.get("is_error") or (p.returncode and not err and not d.get("result")):
            err = str(d.get("result") or f"rc={p.returncode}")[:400]
        fatal = is_fatal(d, err)
    except subprocess.TimeoutExpired:
        err = "timeout"
    except FileNotFoundError:
        err = "claude CLI not found"
    except OSError as e:  # e.g. resources exhausted: a failed call, not a crash
        err = f"{type(e).__name__}: {e}"[:400]
    lat = time.time() - t0
    if err:
        if fatal:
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


def local(prompt, system, schema, timeout=90, url=None):
    """One call to the local model with a JSON-schema `format`. Returns the parsed JSON, or None when no
    local model is configured, it is unreachable (the desktop may be off) or its answer is not JSON.
    The caller validates the fields and falls back to `call` on None."""
    url = (url if url is not None else OLLAMA_URL).rstrip("/")
    if not url:
        return None
    body = {"model": LOCAL_MODEL, "stream": False, "think": False, "format": schema,
            "options": {"temperature": 0},
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}]}
    req = urllib.request.Request(url + "/api/chat", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.load(r)
        return json.loads(d["message"]["content"])
    except (OSError, ValueError, KeyError, TypeError) as e:  # URLError/timeout are OSError
        print(f"local model unavailable, falling back to Claude: {type(e).__name__}: {str(e)[:120]}",
              file=sys.stderr)
        return None
